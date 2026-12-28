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

package org.apache.paimon.mergetree.compact.aggregate;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.casting.CastFieldGetter;
import org.apache.paimon.casting.CastedRow;
import org.apache.paimon.data.shredding.MapSelectedKeysMetadataUtils;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldCollectAggFactory;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldNestedPartialUpdateAggFactory;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldNestedUpdateAggFactory;
import org.apache.paimon.schema.SchemaEvolutionUtil;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeCasts;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.FormatReaderMapping;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/** Resolves the element layout needed to merge projected array fields. */
public final class AggregateReadType {
    private final Function<DataField, DataField> historicalField;

    public AggregateReadType(Function<DataField, DataField> historicalField) {
        this.historicalField = historicalField;
    }

    /** Bind by ID before adding sequence fields. A saved name may now identify another column. */
    public RowType bindFields(RowType projection, RowType original, CoreOptions options) {
        List<String> sequenceFields = options.sequenceField();
        List<DataField> fields = null;
        for (int i = 0; i < projection.getFieldCount(); i++) {
            DataField field = projection.getFields().get(i);
            if (original.containsField(field.id())) {
                DataField source = original.getField(field.id());
                boolean selectedKeys = isMapExtraction(source, field);
                if (selectedKeys) {
                    FormatReaderMapping.Builder.validateSelectedKeys(options, field, source);
                }
                // Keep the complete sequence in its physical types until a winner is chosen.
                if (!field.type().equals(source.type())
                        && (sequenceFields.contains(source.name()) || selectedKeys)) {
                    field = source.newType(completeElement(source.type(), field.type()));
                } else if (!field.name().equals(source.name())) {
                    field = field.newName(source.name());
                } else {
                    continue;
                }
            } else if (original.containsField(field.name())) {
                field = withInternalName(field.copy(true), original, projection);
            } else {
                continue;
            }
            if (fields == null) {
                fields = new ArrayList<>(projection.getFields());
            }
            fields.set(i, field);
        }
        return fields == null ? projection : projection.copy(fields);
    }

    private static boolean isMapExtraction(DataField source, DataField requested) {
        return source.type() instanceof MapType
                && MapSelectedKeysMetadataUtils.isMapSelectedKeysField(requested);
    }

    /** Includes any nested fields needed by an aggregate before the final projection. */
    RowType adjust(
            RowType readType,
            RowType rowType,
            CoreOptions options,
            Function<String, String> functionForField,
            boolean mayHaveRetracts) {
        List<DataField> expanded = null;
        for (int i = 0; i < readType.getFieldCount(); i++) {
            DataField field = readType.getFields().get(i);
            if (!(field.type() instanceof ArrayType) || !rowType.containsField(field.id())) {
                continue;
            }
            DataField original = rowType.getField(field.id());
            DataType fullType = original.type();
            if (!(fullType instanceof ArrayType) || field.type().equals(fullType)) {
                continue;
            }
            ArrayType requested = (ArrayType) field.type();
            DataType element =
                    requiredElementType(
                            options,
                            functionForField.apply(original.name()),
                            original.name(),
                            ((ArrayType) fullType).getElementType(),
                            requested.getElementType(),
                            mayHaveRetracts);
            if (!element.equals(requested.getElementType())) {
                if (expanded == null) {
                    expanded = new ArrayList<>(readType.getFields());
                }
                expanded.set(i, field.newType(requested.newElementType(element)));
            }
        }
        return expanded == null ? readType : readType.copy(expanded);
    }

    static boolean isArrayAggregate(String function) {
        return FieldCollectAggFactory.NAME.equals(function)
                || FieldNestedUpdateAggFactory.NAME.equals(function)
                || FieldNestedPartialUpdateAggFactory.NAME.equals(function);
    }

    private DataType requiredElementType(
            CoreOptions options,
            String function,
            String field,
            DataType full,
            DataType requested,
            boolean mayHaveRetracts) {
        // Even when DELETE removes the record, UPDATE_BEFORE retracts individual elements.
        boolean retract = mayHaveRetracts && !options.fieldAggIgnoreRetract(field);
        if (FieldCollectAggFactory.NAME.equals(function)) {
            return options.fieldCollectAggDistinct(field) || retract
                    ? completeElement(full, requested)
                    : requested;
        }
        boolean update = FieldNestedUpdateAggFactory.NAME.equals(function);
        if (!isArrayAggregate(function)
                || !(full instanceof RowType)
                || !(requested instanceof RowType)) {
            return requested;
        }

        List<String> keys = options.fieldNestedUpdateAggNestedKey(field);
        if (keys.isEmpty()) {
            // Without a key, nested_update retracts by comparing the whole element.
            return retract ? completeElement(full, requested) : requested;
        }
        List<String> required = new ArrayList<>(keys);
        if (update) {
            required.addAll(options.fieldNestedUpdateAggNestedSequenceField(field));
        }
        return completeRow((RowType) full, (RowType) requested, required);
    }

    /** Compare complete rows on two sides. A single side still needs complete sequence fields. */
    public RowType forDiff(
            RowType original,
            RowType projection,
            boolean compareValues,
            CoreOptions options,
            Function<DataField, TableSchema> declaringSchema) {
        List<String> sequenceFields = options.sequenceField();
        List<DataField> fields = new ArrayList<>();
        for (DataField field : original.getFields()) {
            if (!projection.containsField(field.id())) {
                if (compareValues) {
                    fields.add(field);
                }
                continue;
            }
            DataField projected = projection.getField(field.id());
            if (isMapExtraction(field, projected)) {
                FormatReaderMapping.Builder.validateSelectedKeys(options, projected, field);
            }
            DataType requested = projected.type();
            if (!field.type().equals(requested)) {
                // A surviving column may have lost a requested child. Keep the complete
                // comparison layout except for non-sequence arrays on a single side.
                boolean complete =
                        compareValues
                                || !(field.type() instanceof ArrayType)
                                || sequenceFields.contains(field.name());
                field = field.newType(elementReadType(field.type(), requested, complete));
            }
            fields.add(field);
        }
        // A saved projection may request a dropped field. Its output type can be a virtual
        // ROW (MAP keys or VARIANT paths), so compare the declared value before extraction.
        for (DataField projected : projection.getFields()) {
            if (!original.containsField(projected.id())) {
                TableSchema schema = declaringSchema.apply(projected);
                DataField source = schema.logicalRowType().getField(projected.id());
                if (isMapExtraction(source, projected)) {
                    FormatReaderMapping.Builder.validateSelectedKeys(
                            CoreOptions.fromMap(schema.options()), projected, source);
                }
                fields.add(historicalInput(source, projected, original, projection));
            }
        }
        return original.copy(fields);
    }

    /** Use the declared types of the selected fields without changing the aggregate layout. */
    static DataType alignInput(DataType input, DataType source) {
        return alignTypes(input, source, true);
    }

    /** Align cast targets with the merge layout. Field selection happens after conversion. */
    @Nullable
    public static CastedRow outputCast(RowType input, RowType projection) {
        RowType target = (RowType) alignTypes(input, projection, false);
        if (target == input) {
            return null;
        }
        CastFieldGetter[] casts =
                SchemaEvolutionUtil.createIndexCastMapping(target.getFields(), input.getFields())
                        .getCastMapping();
        return casts == null ? null : CastedRow.from(casts);
    }

    private static DataType alignTypes(DataType full, DataType requested, boolean fromFile) {
        // A getter for NOT NULL can read the underlying primitive instead of a stored null.
        // The merge must accept nulls from either declaration, even if the type is unchanged.
        if (fromFile && requested.isNullable() && !full.isNullable()) {
            full = full.nullable();
        }
        // A file missing a dropped field also looks like a pruned projection.
        if (full.is(DataTypeRoot.VARIANT)
                || (fromFile ? full.equals(requested) : requested.isPrunedFrom(full))) {
            return full;
        }
        if (full instanceof RowType && requested instanceof RowType) {
            RowType input = (RowType) full;
            RowType output = (RowType) requested;
            List<DataField> fields = new ArrayList<>();
            for (DataField field : input.getFields()) {
                if (output.containsField(field.id())) {
                    DataField target = output.getField(field.id());
                    if (!isMapExtraction(field, target)) {
                        field = field.newType(alignTypes(field.type(), target.type(), fromFile));
                    }
                } else if (fromFile && !field.type().isNullable()) {
                    // Files written after a drop supply NULL for this field.
                    field = field.copy(true);
                }
                fields.add(field);
            }
            return input.copy(fields);
        }
        if (full instanceof ArrayType && requested instanceof ArrayType) {
            ArrayType array = (ArrayType) full;
            return array.newElementType(
                    alignTypes(
                            array.getElementType(),
                            ((ArrayType) requested).getElementType(),
                            fromFile));
        }
        if (full instanceof MapType && requested instanceof MapType) {
            MapType map = (MapType) full;
            return map.newKeyValueType(
                    alignTypes(map.getKeyType(), ((MapType) requested).getKeyType(), fromFile),
                    alignTypes(map.getValueType(), ((MapType) requested).getValueType(), fromFile));
        }
        if (full instanceof MultisetType && requested instanceof MultisetType) {
            return new MultisetType(
                    full.isNullable(),
                    alignTypes(
                            ((MultisetType) full).getElementType(),
                            ((MultisetType) requested).getElementType(),
                            fromFile));
        }
        if (full.equalsIgnoreNullable(requested)) {
            return full;
        }
        if (fromFile) {
            // A committed schema change can also be an explicit cast (e.g. INT to STRING).
            return DataTypeCasts.supportsCast(full.nullable(), requested.nullable(), true)
                    ? requested.copy(full.isNullable())
                    : full;
        }
        return requested;
    }

    // Keep the snapshot's leaf types for equality, even if the output cast loses precision.
    private DataType completeElement(DataType full, DataType requested) {
        return elementReadType(full, requested, true);
    }

    private DataType elementReadType(DataType full, DataType requested, boolean compareValues) {
        if (full.equals(requested) || (compareValues && requested.isPrunedFrom(full))) {
            return full;
        }
        if (full instanceof RowType && requested instanceof RowType) {
            RowType original = (RowType) full;
            RowType projection = (RowType) requested;
            if (compareValues) {
                // Keep requested historical children that may still exist in older files.
                return completeRow(original, projection, null);
            }
            List<DataField> fields = new ArrayList<>();
            for (DataField field : projection.getFields()) {
                // A single side may still merge files. Decode dropped children using their
                // declared type so discarded values never reach the output conversion.
                DataField source =
                        original.containsField(field.id())
                                ? original.getField(field.id())
                                : historicalField.apply(field).copy(true);
                fields.add(field.newType(elementReadType(source.type(), field.type(), false)));
            }
            return projection.copy(fields);
        }
        if (full instanceof ArrayType && requested instanceof ArrayType) {
            ArrayType original = (ArrayType) full;
            ArrayType array = (ArrayType) requested;
            return (compareValues ? original : array)
                    .newElementType(
                            elementReadType(
                                    original.getElementType(),
                                    array.getElementType(),
                                    compareValues));
        }
        // Even on a single side, decoding pruned keys can collapse distinct entries.
        // Only the keys need to stay intact. Keep pruning map values and sibling fields.
        if (full instanceof MapType && requested instanceof MapType) {
            MapType map = (MapType) requested;
            MapType original = (MapType) full;
            return (compareValues ? original : map)
                    .newKeyValueType(
                            completeElement(original.getKeyType(), map.getKeyType()),
                            elementReadType(
                                    original.getValueType(), map.getValueType(), compareValues));
        }
        // Even a single side can merge multiple runs. Converting a discarded value (for
        // example, a strict VARIANT path) could fail before aggregation chooses the result.
        return full;
    }

    private RowType completeRow(
            RowType original, RowType projection, @Nullable List<String> required) {
        List<DataField> fields = new ArrayList<>();
        // The aggregate is bound to the snapshot's names. Only the output is matched by ID.
        for (DataField field : original.getFields()) {
            boolean needsFullField = required == null || required.contains(field.name());
            if (projection.containsField(field.id())) {
                DataField projected = projection.getField(field.id());
                // A cast can turn a non-null value into null before nested_partial_update.
                DataType type = projected.type();
                if (needsFullField
                        || !type.is(DataTypeFamily.CONSTRUCTED)
                        || isMapExtraction(field, projected)) {
                    type = completeElement(field.type(), type);
                }
                fields.add(field.newType(type));
            } else if (needsFullField) {
                fields.add(field);
            }
        }
        // Schema evolution null-fills newer fields. Give a reused name a unique internal
        // alias so the aggregate still binds to the original field.
        for (DataField field : projection.getFields()) {
            if (original.containsField(field.id())) {
                continue;
            }
            fields.add(historicalInput(historicalField.apply(field), field, original, projection));
        }
        // Preserve the physical nullability, especially for ROWs used as MAP keys.
        return original.copy(fields);
    }

    private DataField historicalInput(
            DataField source, DataField projected, RowType original, RowType projection) {
        // The latest declaration can itself be missing a requested child. Keep physical
        // types until comparison and allow NULL for files written without this field.
        DataType type = completeElement(source.type(), projected.type());
        return withInternalName(source.newType(type).copy(true), original, projection);
    }

    private static DataField withInternalName(
            DataField field, RowType original, RowType projection) {
        String name = "_merge_" + field.id();
        while (original.containsField(name)
                || (projection.containsField(name)
                        && projection.getField(name).id() != field.id())) {
            name = "_" + name;
        }
        return field.newName(name);
    }
}
