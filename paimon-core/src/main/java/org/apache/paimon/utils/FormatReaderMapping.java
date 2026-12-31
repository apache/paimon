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

package org.apache.paimon.utils;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.CoreOptions.MapStorageLayout;
import org.apache.paimon.casting.CastFieldGetter;
import org.apache.paimon.data.shredding.MapSelectedKeysMetadataUtils;
import org.apache.paimon.data.variant.VariantMetadataUtils;
import org.apache.paimon.format.FileFormatDiscover;
import org.apache.paimon.format.FormatReaderFactory;
import org.apache.paimon.partition.PartitionUtils;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateVisitor;
import org.apache.paimon.predicate.SortValue;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.schema.IndexCastMapping;
import org.apache.paimon.schema.SchemaEvolutionUtil;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

import static org.apache.paimon.predicate.PredicateBuilder.excludePredicateWithFields;
import static org.apache.paimon.table.SpecialFields.KEY_FIELD_ID_START;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Class with index mapping and format reader. */
public class FormatReaderMapping {

    // Index mapping from data schema fields to table schema fields, this is used to realize paimon
    // schema evolution. And it combines trimeedKeyMapping, which maps key fields to the value
    // fields
    @Nullable private final int[] indexMapping;
    // help indexMapping to cast different data type
    @Nullable private final CastFieldGetter[] castMapping;
    // partition fields mapping, add partition fields to the read fields
    @Nullable private final Pair<int[], RowType> partitionPair;
    private final FormatReaderFactory readerFactory;
    private final TableSchema dataSchema;
    private final List<Predicate> dataFilters;
    private final Map<String, Integer> systemFields;
    @Nullable private final TopN topN;
    @Nullable private final Integer limit;

    public FormatReaderMapping(
            @Nullable int[] indexMapping,
            @Nullable CastFieldGetter[] castMapping,
            @Nullable int[] trimmedKeyMapping,
            @Nullable Pair<int[], RowType> partitionPair,
            FormatReaderFactory readerFactory,
            TableSchema dataSchema,
            List<Predicate> dataFilters,
            Map<String, Integer> systemFields,
            @Nullable TopN topN,
            @Nullable Integer limit) {
        this.indexMapping = combine(indexMapping, trimmedKeyMapping);
        this.castMapping = castMapping;
        this.readerFactory = readerFactory;
        this.partitionPair = partitionPair;
        this.dataSchema = dataSchema;
        this.dataFilters = dataFilters;
        this.systemFields = systemFields;
        this.topN = topN;
        this.limit = limit;
    }

    private int[] combine(@Nullable int[] indexMapping, @Nullable int[] trimmedKeyMapping) {
        if (indexMapping == null) {
            return trimmedKeyMapping;
        }
        if (trimmedKeyMapping == null) {
            return indexMapping;
        }

        int[] combined = new int[indexMapping.length];

        for (int i = 0; i < indexMapping.length; i++) {
            if (indexMapping[i] < 0) {
                combined[i] = indexMapping[i];
            } else {
                combined[i] = trimmedKeyMapping[indexMapping[i]];
            }
        }
        return combined;
    }

    @Nullable
    public int[] getIndexMapping() {
        return indexMapping;
    }

    @Nullable
    public CastFieldGetter[] getCastMapping() {
        return castMapping;
    }

    @Nullable
    public Pair<int[], RowType> getPartitionPair() {
        return partitionPair;
    }

    public Map<String, Integer> getSystemFields() {
        return systemFields;
    }

    public FormatReaderFactory getReaderFactory() {
        return readerFactory;
    }

    public TableSchema getDataSchema() {
        return dataSchema;
    }

    public List<Predicate> getDataFilters() {
        return dataFilters;
    }

    @Nullable
    public TopN getTopN() {
        return topN;
    }

    @Nullable
    public Integer getLimit() {
        return limit;
    }

    /** Builder for {@link FormatReaderMapping}. */
    public static class Builder {

        private final FileFormatDiscover formatDiscover;
        private final List<DataField> readFields;
        private final Function<TableSchema, List<DataField>> fieldsExtractor;
        @Nullable private final List<Predicate> filters;
        @Nullable private final TopN topN;
        @Nullable private final Integer limit;
        private final boolean nestedFieldEnabled;

        public Builder(
                FileFormatDiscover formatDiscover,
                List<DataField> readFields,
                Function<TableSchema, List<DataField>> fieldsExtractor,
                @Nullable List<Predicate> filters,
                @Nullable TopN topN,
                @Nullable Integer limit) {
            this(formatDiscover, readFields, fieldsExtractor, filters, topN, limit, false);
        }

        public Builder(
                FileFormatDiscover formatDiscover,
                List<DataField> readFields,
                Function<TableSchema, List<DataField>> fieldsExtractor,
                @Nullable List<Predicate> filters,
                @Nullable TopN topN,
                @Nullable Integer limit,
                boolean nestedFieldEnabled) {
            this.formatDiscover = formatDiscover;
            this.readFields = readFields;
            this.fieldsExtractor = fieldsExtractor;
            this.filters = filters;
            this.topN = topN;
            this.limit = limit;
            this.nestedFieldEnabled = nestedFieldEnabled;
        }

        /**
         * There are three steps here to build {@link FormatReaderMapping}:
         *
         * <p>1. Calculate the readDataFields, which is what we intend to read from the data schema.
         * Meanwhile, generate the indexCastMapping, which is used to map the index of the
         * readDataFields to the index of the data schema.
         *
         * <p>2. Calculate the mapping to trim _KEY_ fields. For example: we want _KEY_a, _KEY_b,
         * _FIELD_SEQUENCE, _ROW_KIND, a, b, c, d, e, f, g from the data, but actually we don't need
         * to read _KEY_a and a, _KEY_b and b the same time, so we need to trim them. So we mapping
         * it: read before: _KEY_a, _KEY_b, _FIELD_SEQUENCE, _ROW_KIND, a, b, c, d, e, f, g read
         * after: a, b, _FIELD_SEQUENCE, _ROW_KIND, c, d, e, f, g and the mapping is
         * [0,1,2,3,0,1,4,5,6,7,8], it converts the [read after] columns to [read before] columns.
         *
         * <p>3. We want read much fewer fields than readDataFields, so we kick out the partition
         * fields. We generate the partitionMappingAndFieldsWithoutPartitionPair which helps reduce
         * the real read fields and tell us how to map it back.
         */
        public FormatReaderMapping build(
                String formatIdentifier,
                TableSchema tableSchema,
                TableSchema dataSchema,
                List<DataField> expectedFields,
                boolean enabledFilterPushDown) {

            // extract the whole data fields in logic.
            List<DataField> allDataFieldsInFile =
                    new ArrayList<>(fieldsExtractor.apply(dataSchema));
            Map<String, Integer> systemFields = findSystemFields(expectedFields);

            Set<Integer> selectedKeysFieldIds = selectedKeysFieldIds(tableSchema, expectedFields);
            List<DataField> readDataFields =
                    readDataFields(
                            allDataFieldsInFile,
                            expectedFields,
                            selectedKeysFieldIds,
                            nestedFieldEnabled);
            IndexCastMapping indexCastMapping =
                    SchemaEvolutionUtil.createIndexCastMapping(expectedFields, readDataFields);

            // map from key fields reading to value fields reading
            Pair<int[], RowType> trimmedKeyPair =
                    trimKeyFields(readDataFields, allDataFieldsInFile);
            // build partition mapping and filter partition fields
            Pair<Pair<int[], RowType>, List<DataField>> trimmedResult =
                    PartitionUtils.trimPartitionFields(
                            dataSchema, trimmedKeyPair.getRight().getFields());
            Pair<int[], RowType> partitionMapping = trimmedResult.getLeft();

            RowType actualReadRowType = new RowType(trimmedResult.getRight());

            // build read filters
            List<Predicate> readFilters =
                    enabledFilterPushDown ? readFilters(filters, tableSchema, dataSchema) : null;
            // a data filter may not be pushed down to this file, TopN and limit must wait for it
            boolean pushTopNAndLimit = onlyPartitionFilters(tableSchema);

            return new FormatReaderMapping(
                    indexCastMapping.getIndexMapping(),
                    indexCastMapping.getCastMapping(),
                    trimmedKeyPair.getLeft(),
                    partitionMapping,
                    formatDiscover
                            .discover(formatIdentifier)
                            .createReaderFactory(
                                    new RowType(allDataFieldsInFile),
                                    actualReadRowType,
                                    readFilters),
                    dataSchema,
                    readFilters,
                    systemFields,
                    pushTopNAndLimit ? evolutionTopN(tableSchema, dataSchema) : null,
                    pushTopNAndLimit ? limit : null);
        }

        /** All rows of a file have the same partition, so partition filters keep all or none. */
        private boolean onlyPartitionFilters(TableSchema tableSchema) {
            if (filters == null) {
                return true;
            }
            List<String> partitionKeys = tableSchema.partitionKeys();
            for (Predicate filter : filters) {
                if (!partitionKeys.containsAll(PredicateVisitor.collectFieldNames(filter))) {
                    return false;
                }
            }
            return true;
        }

        @Nullable
        private TopN evolutionTopN(TableSchema tableSchema, TableSchema dataSchema) {
            TopN pushTopN = topN;
            if (pushTopN != null) {
                Map<String, DataField> tableFields = tableSchema.nameToFieldMap();
                Map<Integer, DataField> dataFields = dataSchema.idToFieldMap();
                for (SortValue value : pushTopN.orders()) {
                    DataField tableField = tableFields.get(value.field().name());
                    DataField dataField = dataFields.get(tableField.id());
                    if (!Objects.equals(tableField, dataField)) {
                        pushTopN = null;
                        break;
                    }
                }
            }
            return pushTopN;
        }

        public FormatReaderMapping build(
                String formatIdentifier, TableSchema tableSchema, TableSchema dataSchema) {
            return build(formatIdentifier, tableSchema, dataSchema, readFields, true);
        }

        private Map<String, Integer> findSystemFields(List<DataField> readTableFields) {
            Map<String, Integer> systemFields = new HashMap<>();
            for (int i = 0; i < readTableFields.size(); i++) {
                DataField field = readTableFields.get(i);
                if (SpecialFields.isSystemField(field.name())) {
                    systemFields.put(field.name(), i);
                }
            }
            return systemFields;
        }

        static Pair<int[], RowType> trimKeyFields(
                List<DataField> fieldsWithoutPartition, List<DataField> fields) {
            int[] map = new int[fieldsWithoutPartition.size()];
            List<DataField> trimmedFields = new ArrayList<>();
            Map<Integer, DataField> fieldMap = new HashMap<>();
            Map<Integer, Integer> positionMap = new HashMap<>();

            for (DataField field : fields) {
                fieldMap.put(field.id(), field);
            }

            for (int i = 0; i < fieldsWithoutPartition.size(); i++) {
                DataField field = fieldsWithoutPartition.get(i);
                boolean keyField = SpecialFields.isKeyField(field.name());
                int id = keyField ? field.id() - KEY_FIELD_ID_START : field.id();
                // field in data schema
                DataField f = fieldMap.get(id);

                if (f != null) {
                    if (positionMap.containsKey(id)) {
                        map[i] = positionMap.get(id);
                    } else {
                        map[i] = positionMap.computeIfAbsent(id, k -> trimmedFields.size());
                        // If the target field is not key field, we remain what it is, because it
                        // may be projected. Example: the target field is a row type, but only read
                        // the few fields in it. If we simply trimmedFields.add(f), we will read
                        // more fields than we need.
                        trimmedFields.add(keyField ? f : field);
                    }
                } else {
                    throw new RuntimeException("Can't find field with id: " + id + " in fields.");
                }
            }

            return Pair.of(map, new RowType(trimmedFields));
        }

        private List<DataField> readDataFields(
                List<DataField> allDataFields,
                List<DataField> expectedFields,
                Set<Integer> selectedKeysFieldIds) {
            return readDataFields(allDataFields, expectedFields, selectedKeysFieldIds, false);
        }

        private List<DataField> readDataFields(
                List<DataField> allDataFields,
                List<DataField> expectedFields,
                Set<Integer> selectedKeysFieldIds,
                boolean nestedFieldEnabled) {
            List<DataField> readDataFields = new ArrayList<>();
            for (DataField dataField : allDataFields) {
                expectedFields.stream()
                        .filter(f -> f.id() == dataField.id())
                        .findFirst()
                        .ifPresent(
                                field -> {
                                    if (selectedKeysFieldIds.contains(field.id())) {
                                        checkSelectedKeysDataField(dataField);
                                        readDataFields.add(selectedKeysDataField(field, dataField));
                                        return;
                                    }

                                    DataType prunedType =
                                            pruneDataType(
                                                    field.type(),
                                                    dataField.type(),
                                                    nestedFieldEnabled);
                                    if (prunedType != null) {
                                        readDataFields.add(dataField.newType(prunedType));
                                    }
                                });
            }
            return readDataFields;
        }

        private DataField selectedKeysDataField(DataField expectedField, DataField dataField) {
            RowType selectedKeysType = (RowType) expectedField.type();
            DataType dataValueType = ((MapType) dataField.type()).getValueType();
            List<DataField> selectedKeysDataFields = new ArrayList<>();
            for (DataField selectedKeyField : selectedKeysType.getFields()) {
                selectedKeysDataFields.add(
                        selectedKeyField.newType(
                                dataValueType.copy(selectedKeyField.type().isNullable())));
            }
            return dataField
                    .newType(selectedKeysType.copy(selectedKeysDataFields))
                    .newDescription(expectedField.description());
        }

        private void checkSelectedKeysDataField(DataField dataField) {
            checkArgument(
                    dataField.type() instanceof MapType,
                    "Selected-key MAP field %s should be MAP type in data schema.",
                    dataField.name());
        }

        private Set<Integer> selectedKeysFieldIds(
                TableSchema tableSchema, List<DataField> expectedFields) {
            CoreOptions options = CoreOptions.fromMap(tableSchema.options());
            Map<Integer, DataField> tableFields = tableSchema.idToFieldMap();
            Set<Integer> selectedKeysFieldIds = new HashSet<>();
            for (DataField expectedField : expectedFields) {
                DataField tableField = tableFields.get(expectedField.id());
                if (MapSelectedKeysMetadataUtils.isMapSelectedKeysField(expectedField)
                        && tableField != null
                        && tableField.type() instanceof MapType) {
                    validateSelectedKeys(options, expectedField, tableField);
                    selectedKeysFieldIds.add(expectedField.id());
                }
            }
            return selectedKeysFieldIds;
        }

        /** Also used when aggregation reads a complete MAP and extracts the keys after merging. */
        public static void validateSelectedKeys(
                CoreOptions options, DataField expectedField, DataField tableField) {
            checkArgument(
                    options.mapStorageLayout(tableField.name())
                            == MapStorageLayout.SHARED_SHREDDING,
                    "Selected-key MAP pushdown only supports top-level shared-shredding MAP field: %s.",
                    tableField.name());
            RowType selectedKeysType = (RowType) expectedField.type();
            DataType mapValueType = ((MapType) tableField.type()).getValueType();
            for (DataField selectedKeyField : selectedKeysType.getFields()) {
                checkArgument(
                        selectedKeyField.type().equalsIgnoreNullable(mapValueType),
                        "Selected-key MAP pushdown does not support pruning MAP value fields: %s.",
                        tableField.name());
            }
        }

        @Nullable
        private DataType pruneDataType(
                DataType readType, DataType dataType, boolean preserveRowStructure) {
            switch (readType.getTypeRoot()) {
                case ROW:
                    RowType r = (RowType) readType;
                    if (VariantMetadataUtils.isVariantRowType(r)) {
                        return readType;
                    }
                    RowType d = (RowType) dataType;
                    ArrayList<DataField> newFields = new ArrayList<>();
                    for (DataField rf : r.getFields()) {
                        if (d.containsField(rf.id())) {
                            DataField df = d.getField(rf.id());
                            DataType newType =
                                    pruneDataType(rf.type(), df.type(), preserveRowStructure);
                            if (newType == null) {
                                continue;
                            }
                            newFields.add(df.newType(newType));
                        }
                    }
                    if (newFields.isEmpty()) {
                        // Every requested child may have been added after this file was written.
                        // Keep one physical child as a hidden anchor so the format reader can
                        // preserve the ROW's nullness and row count; the schema-evolution cast
                        // projects it away and null-fills the requested children.
                        if (!preserveRowStructure || d.getFields().isEmpty()) {
                            return null;
                        }
                        return smallestProjection(d);
                    }
                    return d.copy(newFields);
                case MAP:
                    DataType keyType =
                            pruneDataType(
                                    ((MapType) readType).getKeyType(),
                                    ((MapType) dataType).getKeyType(),
                                    preserveRowStructure);
                    DataType valueType =
                            pruneDataType(
                                    ((MapType) readType).getValueType(),
                                    ((MapType) dataType).getValueType(),
                                    preserveRowStructure);
                    if (keyType == null || valueType == null) {
                        return null;
                    }
                    return ((MapType) dataType).newKeyValueType(keyType, valueType);
                case ARRAY:
                    // Read a physical child even when all requested fields are new. Otherwise
                    // an existing array of rows would be indistinguishable from a null array.
                    DataType elementType =
                            pruneDataType(
                                    ((ArrayType) readType).getElementType(),
                                    ((ArrayType) dataType).getElementType(),
                                    true);
                    if (elementType == null) {
                        return null;
                    }
                    return ((ArrayType) dataType).newElementType(elementType);
                default:
                    return dataType;
            }
        }

        // Read only enough of one child to recover the containing row's nullness.
        // Collections can themselves contain wide rows. Maps require both key and value.
        private static DataType smallestProjection(DataType type) {
            if (type instanceof ArrayType) {
                ArrayType array = (ArrayType) type;
                return array.newElementType(smallestProjection(array.getElementType()));
            }
            if (type instanceof MapType) {
                MapType map = (MapType) type;
                return map.newKeyValueType(
                        smallestProjection(map.getKeyType()),
                        smallestProjection(map.getValueType()));
            }
            if (!(type instanceof RowType)) {
                return type;
            }

            RowType row = (RowType) type;
            DataField best = null;
            for (DataField field : row.getFields()) {
                DataType projected = smallestProjection(field.type());
                if (best == null || anchorSize(projected) < anchorSize(best.type())) {
                    best = field.newType(projected);
                }
            }
            return best == null ? row : row.copy(Collections.singletonList(best));
        }

        // A projected ROW has one child. Prefer a bounded leaf reachable through ROWs
        // alone, since a collection's default size describes just one entry.
        private static long anchorSize(DataType type) {
            while (type instanceof RowType && ((RowType) type).getFieldCount() == 1) {
                type = ((RowType) type).getTypeAt(0);
            }
            // Use declared lengths for strings and binary fields. The default estimate
            // for an unbounded value can be much smaller than the actual payload.
            int size = type.defaultSize();
            if (type.isAnyOf(DataTypeFamily.NUMERIC, DataTypeFamily.DATETIME)
                    || type.is(DataTypeRoot.BOOLEAN)
                    || (type.isAnyOf(DataTypeFamily.CHARACTER_STRING, DataTypeFamily.BINARY_STRING)
                            && DataTypeChecks.getLength(type) < Integer.MAX_VALUE)) {
                return size;
            }
            return (long) Integer.MAX_VALUE + size;
        }

        private List<Predicate> readFilters(
                List<Predicate> filters, TableSchema tableSchema, TableSchema fileSchema) {
            List<Predicate> dataFilters =
                    tableSchema.id() == fileSchema.id()
                            ? filters
                            : SchemaEvolutionUtil.devolveFilters(
                                    tableSchema.fields(), fileSchema.fields(), filters, false);

            // Skip pushing down partition filters to reader.
            return excludePredicateWithFields(
                    dataFilters, new HashSet<>(fileSchema.partitionKeys()));
        }
    }
}
