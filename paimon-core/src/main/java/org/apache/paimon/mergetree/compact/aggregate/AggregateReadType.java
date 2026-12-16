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
import org.apache.paimon.data.shredding.MapSelectedKeysMetadataUtils;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldCollectAggFactory;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldNestedPartialUpdateAggFactory;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldNestedUpdateAggFactory;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/** Resolves the element layout needed to merge projected array fields. */
public final class AggregateReadType {
    private AggregateReadType() {}

    /** Includes any nested fields needed by an aggregate before the final projection. */
    public static RowType adjust(
            RowType readType,
            RowType rowType,
            CoreOptions options,
            Function<String, String> functionForField) {
        return adjust(readType, rowType, options, functionForField, true);
    }

    static RowType adjust(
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
            DataType fullType = rowType.getField(field.id()).type();
            if (!(fullType instanceof ArrayType) || field.type().equals(fullType)) {
                continue;
            }
            ArrayType requested = (ArrayType) field.type();
            DataType element =
                    requiredElementType(
                            options,
                            functionForField.apply(field.name()),
                            field.name(),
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

    private static DataType requiredElementType(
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

    /** Restores missing fields for DIFF while preserving leaf casts. */
    public static RowType forComparison(RowType original, RowType projection) {
        return completeRow(original, projection, null);
    }

    // Restore missing fields for equality comparisons, preserving requested leaf casts.
    private static DataType completeElement(DataType full, DataType requested) {
        if (full.equals(requested)) {
            return requested;
        }
        if (full instanceof RowType && requested instanceof RowType) {
            return forComparison((RowType) full, (RowType) requested);
        }
        if (full instanceof ArrayType && requested instanceof ArrayType) {
            ArrayType array = (ArrayType) requested;
            return array.newElementType(
                    completeElement(((ArrayType) full).getElementType(), array.getElementType()));
        }
        if (full instanceof MapType && requested instanceof MapType) {
            MapType map = (MapType) requested;
            MapType original = (MapType) full;
            return map.newKeyValueType(
                    completeElement(original.getKeyType(), map.getKeyType()),
                    completeElement(original.getValueType(), map.getValueType()));
        }
        return full.is(DataTypeRoot.VARIANT) ? full : requested;
    }

    private static RowType completeRow(
            RowType original, RowType projection, @Nullable List<String> required) {
        List<DataField> fields = new ArrayList<>();
        // The aggregate is bound to the snapshot's names. Only the output is matched by ID.
        for (DataField field : original.getFields()) {
            boolean needsFullField = required == null || required.contains(field.name());
            if (projection.containsField(field.id())) {
                DataField projected = projection.getField(field.id());
                // A selected MAP key is represented as a ROW only in the output.
                if (field.type() instanceof MapType
                        && MapSelectedKeysMetadataUtils.isMapSelectedKeysField(projected)) {
                    fields.add(field);
                    continue;
                }
                DataType type = projected.type();
                fields.add(
                        field.newType(needsFullField ? completeElement(field.type(), type) : type));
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
            if (original.containsField(field.name())) {
                field = withInternalName(field, original, projection);
            }
            fields.add(field);
        }
        return projection.copy(fields);
    }

    private static DataField withInternalName(
            DataField field, RowType original, RowType projection) {
        String name = "_merge_" + field.id();
        while (original.containsField(name) || projection.containsField(name)) {
            name = "_" + name;
        }
        return field.newName(name);
    }
}
