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

package org.apache.paimon.schema;

import org.apache.paimon.casting.CastElementGetter;
import org.apache.paimon.casting.CastExecutor;
import org.apache.paimon.casting.CastExecutors;
import org.apache.paimon.casting.CastFieldGetter;
import org.apache.paimon.casting.CastedArray;
import org.apache.paimon.casting.CastedMap;
import org.apache.paimon.casting.CastedRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateReplaceVisitor;
import org.apache.paimon.predicate.PredicateVisitor;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VarCharType;
import org.apache.paimon.utils.InternalRowUtils;
import org.apache.paimon.utils.ProjectedRow;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.apache.paimon.utils.Preconditions.checkNotNull;
import static org.apache.paimon.utils.Preconditions.checkState;

/** Utils for schema evolution. */
public class SchemaEvolutionUtil {

    private static final int NULL_FIELD_INDEX = -1;

    /**
     * Create index mapping from table fields to underlying data fields. For example, the table and
     * data fields are as follows
     *
     * <ul>
     *   <li>table fields: 1->c, 6->b, 3->a
     *   <li>data fields: 1->a, 3->c
     * </ul>
     *
     * <p>We can get the index mapping [0, -1, 1], in which 0 is the index of table field 1->c in
     * data fields, -1 is the index of 6->b in data fields and 1 is the index of 3->a in data
     * fields.
     *
     * @param tableFields the fields of table
     * @param dataFields the fields of underlying data
     * @return the index mapping
     */
    @Nullable
    public static int[] createIndexMapping(
            List<DataField> tableFields, List<DataField> dataFields) {
        int[] indexMapping = new int[tableFields.size()];
        Map<Integer, Integer> fieldIdToIndex = new HashMap<>();
        for (int i = 0; i < dataFields.size(); i++) {
            fieldIdToIndex.put(dataFields.get(i).id(), i);
        }

        for (int i = 0; i < tableFields.size(); i++) {
            int fieldId = tableFields.get(i).id();
            Integer dataFieldIndex = fieldIdToIndex.get(fieldId);
            if (dataFieldIndex != null) {
                indexMapping[i] = dataFieldIndex;
            } else {
                indexMapping[i] = NULL_FIELD_INDEX;
            }
        }

        for (int i = 0; i < indexMapping.length; i++) {
            if (indexMapping[i] != i) {
                return indexMapping;
            }
        }
        return null;
    }

    /** Create index mapping from table fields to underlying data fields. */
    public static IndexCastMapping createIndexCastMapping(
            List<DataField> tableFields, List<DataField> dataFields) {
        return createIndexCastMapping(tableFields, dataFields, Collections.emptySet());
    }

    /** Preserve merge keys and ordering when reading fields from older schemas. */
    public static IndexCastMapping createIndexCastMapping(
            List<DataField> tableFields, List<DataField> dataFields, Set<Integer> mergeFieldIds) {
        int[] indexMapping = createIndexMapping(tableFields, dataFields);
        CastFieldGetter[] castMapping =
                createCastFieldGetterMapping(tableFields, dataFields, indexMapping, mergeFieldIds);
        return new IndexCastMapping() {
            @Nullable
            @Override
            public int[] getIndexMapping() {
                return indexMapping;
            }

            @Nullable
            @Override
            public CastFieldGetter[] getCastMapping() {
                return castMapping;
            }
        };
    }

    /**
     * When pushing down filters after schema evolution, we should devolve the literals from new
     * types (in dataFields) to original types (in tableFields). We will visit all predicate in
     * filters, reset its field index, name and type, and ignore predicate if the field is not
     * exist.
     *
     * <p>Precondition: field names in {@code tableFields} and physical field IDs in {@code
     * dataFields} are unique (enforced by {@link TableSchema} and {@link RowType}).
     *
     * @param tableFields the table fields
     * @param dataFields the underlying data fields
     * @param filters the filters
     * @param keepNewFieldFilter true if keep new field filter, the new field filter needs to be
     *     properly handled
     * @return the data filters
     */
    public static List<Predicate> devolveFilters(
            List<DataField> tableFields,
            List<DataField> dataFields,
            List<Predicate> filters,
            boolean keepNewFieldFilter) {
        if (filters == null || filters.isEmpty()) {
            return Collections.emptyList();
        }

        Set<String> referencedFieldNames = new HashSet<>();
        PredicateVisitor<Void> fieldNameCollector =
                new PredicateVisitor<Void>() {
                    @Override
                    public Void visit(LeafPredicate predicate) {
                        predicate
                                .fieldRefOptional()
                                .ifPresent(fieldRef -> referencedFieldNames.add(fieldRef.name()));
                        return null;
                    }

                    @Override
                    public Void visit(CompoundPredicate predicate) {
                        for (Predicate child : predicate.children()) {
                            child.visit(this);
                        }
                        return null;
                    }
                };
        for (Predicate predicate : filters) {
            predicate.visit(fieldNameCollector);
        }
        if (referencedFieldNames.isEmpty()) {
            return Collections.emptyList();
        }

        Map<String, DataField> nameToTableFields =
                new HashMap<>((int) (referencedFieldNames.size() / 0.75f) + 1);
        for (DataField field : tableFields) {
            if (referencedFieldNames.contains(field.name())) {
                nameToTableFields.put(field.name(), field);
                if (nameToTableFields.size() == referencedFieldNames.size()) {
                    break;
                }
            }
        }

        Map<Integer, DataField> idToDataFields =
                new HashMap<>((int) (nameToTableFields.size() / 0.75f) + 1);
        Map<Integer, Integer> idToDataIndex =
                new HashMap<>((int) (nameToTableFields.size() / 0.75f) + 1);
        if (!nameToTableFields.isEmpty()) {
            Set<Integer> targetFieldIds =
                    new HashSet<>((int) (nameToTableFields.size() / 0.75f) + 1);
            for (DataField field : nameToTableFields.values()) {
                targetFieldIds.add(field.id());
            }
            for (int i = 0; i < dataFields.size(); i++) {
                DataField field = dataFields.get(i);
                int fieldId = field.id();
                if (targetFieldIds.contains(fieldId)) {
                    idToDataFields.put(fieldId, field);
                    idToDataIndex.put(fieldId, i);
                    if (idToDataFields.size() == targetFieldIds.size()) {
                        break;
                    }
                }
            }
        }

        List<Predicate> dataFilters = new ArrayList<>(filters.size());
        PredicateReplaceVisitor visitor =
                predicate -> {
                    Optional<FieldRef> fieldRefOptional = predicate.fieldRefOptional();
                    if (!fieldRefOptional.isPresent()) {
                        return Optional.empty();
                    }
                    FieldRef fieldRef = fieldRefOptional.get();
                    DataField tableField =
                            checkNotNull(
                                    nameToTableFields.get(fieldRef.name()),
                                    String.format("Find no field %s", fieldRef.name()));
                    DataField dataField = idToDataFields.get(tableField.id());
                    if (dataField == null) {
                        return keepNewFieldFilter ? Optional.of(predicate) : Optional.empty();
                    }

                    int dataIndex = idToDataIndex.get(dataField.id());
                    return CastExecutors.castLiteralsWithEvolution(
                                    predicate.literals(), fieldRef.type(), dataField.type())
                            .map(
                                    literals ->
                                            new LeafPredicate(
                                                    predicate.function(),
                                                    dataField.type(),
                                                    dataIndex,
                                                    dataField.name(),
                                                    literals));
                };

        for (Predicate predicate : filters) {
            predicate.visit(visitor).ifPresent(dataFilters::add);
        }
        return dataFilters;
    }

    /**
     * Create getter and casting mapping from table fields to underlying data fields with given
     * index mapping. For example, the table and data fields are as follows
     *
     * <ul>
     *   <li>table fields: 1->c INT, 6->b STRING, 3->a BIGINT
     *   <li>data fields: 1->a BIGINT, 3->c DOUBLE
     * </ul>
     *
     * <p>We can get the column types (1->a BIGINT), (3->c DOUBLE) from data fields for (1->c INT)
     * and (3->a BIGINT) in table fields through index mapping [0, -1, 1], then compare the data
     * type and create getter and casting mapping.
     *
     * @param tableFields the fields of table
     * @param dataFields the fields of underlying data
     * @param indexMapping the index mapping from table fields to data fields
     * @return the getter and casting mapping
     */
    private static CastFieldGetter[] createCastFieldGetterMapping(
            List<DataField> tableFields,
            List<DataField> dataFields,
            int[] indexMapping,
            Set<Integer> mergeFieldIds) {
        CastFieldGetter[] converterMapping = new CastFieldGetter[tableFields.size()];
        boolean castExist = false;

        for (int i = 0; i < tableFields.size(); i++) {
            DataField tableField = tableFields.get(i);
            int dataIndex = indexMapping == null ? i : indexMapping[i];
            if (dataIndex < 0) {
                converterMapping[i] =
                        new CastFieldGetter(
                                row -> null,
                                CastExecutors.identityCastExecutor(),
                                tableField.name());
            } else {
                DataField dataField = dataFields.get(dataIndex);
                if (!dataField.type().equalsIgnoreNullable(tableField.type())) {
                    castExist = true;
                }

                // Create getter with index i and projected row data will convert to underlying data
                converterMapping[i] =
                        new CastFieldGetter(
                                InternalRowUtils.createNullCheckingFieldGetter(dataField.type(), i),
                                createCastExecutor(
                                        dataField.type(),
                                        tableField.type(),
                                        tableField.id(),
                                        mergeFieldIds),
                                tableField.name());
            }
        }

        return castExist ? converterMapping : null;
    }

    private static CastExecutor<?, ?> createCastExecutor(
            DataType inputType, DataType targetType, int fieldId, Set<Integer> mergeFieldIds) {
        if (targetType.equalsIgnoreNullable(inputType)) {
            return CastExecutors.identityCastExecutor();
        } else if (inputType instanceof RowType && targetType instanceof RowType) {
            return createRowCastExecutor((RowType) inputType, (RowType) targetType, mergeFieldIds);
        } else if (inputType instanceof ArrayType && targetType instanceof ArrayType) {
            return createArrayCastExecutor(
                    (ArrayType) inputType, (ArrayType) targetType, fieldId, mergeFieldIds);
        } else if (inputType instanceof MapType && targetType instanceof MapType) {
            return createMapCastExecutor(
                    (MapType) inputType, (MapType) targetType, fieldId, mergeFieldIds);
        } else {
            if (mergeFieldIds.contains(fieldId)) {
                if (inputType.isAnyOf(DataTypeRoot.ARRAY, DataTypeRoot.MAP, DataTypeRoot.ROW)
                        && targetType.is(DataTypeFamily.CHARACTER_STRING)) {
                    // Truncation or padding could turn distinct keys or sequence values into a tie.
                    targetType = VarCharType.STRING_TYPE;
                } else if (inputType.is(DataTypeRoot.TIME_WITHOUT_TIME_ZONE)) {
                    // Older readers compared milliseconds even for lower precision merge fields.
                    if (targetType.is(DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE)
                            && DataTypeChecks.getPrecision(targetType) < 3) {
                        targetType = DataTypes.TIMESTAMP_MILLIS();
                    } else if (targetType.is(DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE)
                            && DataTypeChecks.getPrecision(targetType) < 3) {
                        targetType = DataTypes.TIMESTAMP_LTZ_MILLIS();
                    }
                }
            }
            return checkNotNull(
                    CastExecutors.resolve(inputType, targetType),
                    "Cannot cast from type %s to type %s",
                    inputType,
                    targetType);
        }
    }

    private static CastExecutor<InternalRow, InternalRow> createRowCastExecutor(
            RowType inputType, RowType targetType, Set<Integer> mergeFieldIds) {
        int[] indexMapping = createIndexMapping(targetType.getFields(), inputType.getFields());
        CastFieldGetter[] castFieldGetters =
                createCastFieldGetterMapping(
                        targetType.getFields(), inputType.getFields(), indexMapping, mergeFieldIds);

        // A collection can retain more than one converted element. Share the mapping, but
        // bind each view to its own input so the next cast cannot change earlier elements.
        return value -> {
            if (indexMapping != null) {
                value = ProjectedRow.from(indexMapping).replaceRow(value);
            }
            if (castFieldGetters != null) {
                value = CastedRow.from(castFieldGetters).replaceRow(value);
            }
            return value;
        };
    }

    private static CastExecutor<InternalArray, InternalArray> createArrayCastExecutor(
            ArrayType inputType, ArrayType targetType, int fieldId, Set<Integer> mergeFieldIds) {
        CastElementGetter castElementGetter =
                new CastElementGetter(
                        InternalArray.createElementGetter(inputType.getElementType()),
                        createCastExecutor(
                                inputType.getElementType(),
                                targetType.getElementType(),
                                fieldId,
                                mergeFieldIds));

        // A merge may retain an array while reading another file with the same schema.
        return array -> CastedArray.from(castElementGetter).replaceArray(array);
    }

    private static CastExecutor<InternalMap, InternalMap> createMapCastExecutor(
            MapType inputType, MapType targetType, int fieldId, Set<Integer> mergeFieldIds) {
        checkState(
                inputType.getKeyType().equals(targetType.getKeyType()),
                "Cannot cast map type %s to map type %s, because they have different key types.",
                inputType.getKeyType(),
                targetType.getKeyType());
        CastElementGetter castElementGetter =
                new CastElementGetter(
                        InternalArray.createElementGetter(inputType.getValueType()),
                        createCastExecutor(
                                inputType.getValueType(),
                                targetType.getValueType(),
                                fieldId,
                                mergeFieldIds));

        // A collection may retain multiple maps converted by the same executor.
        return map -> CastedMap.from(castElementGetter).replaceMap(map);
    }
}
