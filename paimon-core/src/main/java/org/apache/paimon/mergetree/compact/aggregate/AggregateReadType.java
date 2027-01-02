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
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldCollectAggFactory;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldNestedPartialUpdateAggFactory;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldNestedUpdateAggFactory;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowType;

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
                            requested.getElementType());
            if (!element.equals(requested.getElementType())) {
                if (expanded == null) {
                    expanded = new ArrayList<>(readType.getFields());
                }
                expanded.set(i, field.newType(requested.newElementType(element)));
            }
        }
        return expanded == null ? readType : readType.copy(expanded);
    }

    private static DataType requiredElementType(
            CoreOptions options, String function, String field, DataType full, DataType requested) {
        // Removing the record on DELETE still leaves UPDATE_BEFORE to retract field values.
        boolean retract = !options.fieldAggIgnoreRetract(field);
        if (FieldCollectAggFactory.NAME.equals(function)) {
            return options.fieldCollectAggDistinct(field) || retract
                    ? completeElement(full, requested)
                    : requested;
        }
        boolean update = FieldNestedUpdateAggFactory.NAME.equals(function);
        if ((!update && !FieldNestedPartialUpdateAggFactory.NAME.equals(function))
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
        RowType projection = (RowType) requested;
        List<DataField> fields = new ArrayList<>(projection.getFields());
        for (DataField child : ((RowType) full).getFields()) {
            if (required.contains(child.name())) {
                int pos = projection.getFieldIndex(child.name());
                if (pos < 0) {
                    fields.add(child);
                } else {
                    fields.set(
                            pos,
                            child.newType(completeElement(child.type(), fields.get(pos).type())));
                }
            }
        }
        return projection.copy(fields);
    }

    // Restore missing fields for equality comparisons, preserving requested leaf casts.
    private static DataType completeElement(DataType full, DataType requested) {
        if (full.equals(requested)) {
            return requested;
        }
        if (full instanceof RowType && requested instanceof RowType) {
            RowType projection = (RowType) requested;
            List<DataField> fields = new ArrayList<>();
            for (DataField field : ((RowType) full).getFields()) {
                fields.add(
                        projection.containsField(field.id())
                                ? field.newType(
                                        completeElement(
                                                field.type(),
                                                projection.getField(field.id()).type()))
                                : field);
            }
            return projection.copy(fields);
        }
        if (full instanceof ArrayType && requested instanceof ArrayType) {
            ArrayType array = (ArrayType) requested;
            return array.newElementType(
                    completeElement(((ArrayType) full).getElementType(), array.getElementType()));
        }
        if (full instanceof MultisetType && requested instanceof MultisetType) {
            return new MultisetType(
                    requested.isNullable(),
                    completeElement(
                            ((MultisetType) full).getElementType(),
                            ((MultisetType) requested).getElementType()));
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
}
