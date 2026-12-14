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

package org.apache.paimon.predicate;

import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InternalRowUtils;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Projects one direct field from each row element without exposing top-level field statistics. */
public class ArrayFieldTransform implements Transform {
    private static final long serialVersionUID = 1L;
    public static final String NAME = "ARRAY_FIELD";
    private final FieldRef fieldRef;
    private final int fieldId;
    private transient DataType outputType;
    private transient int elementFieldCount;
    private transient InternalRow.FieldGetter fieldGetter;

    @JsonCreator
    public ArrayFieldTransform(
            @JsonProperty("fieldRef") FieldRef fieldRef, @JsonProperty("fieldId") int fieldId) {
        checkArgument(fieldRef != null, "fieldRef cannot be null");
        this.fieldRef = fieldRef;
        this.fieldId = fieldId;
        checkArgument(
                fieldRef.type() instanceof ArrayType
                        && ((ArrayType) fieldRef.type()).getElementType() instanceof RowType,
                "Expected ARRAY<ROW>, got %s",
                fieldRef.type());
        initialize();
    }

    @JsonProperty("fieldRef")
    public FieldRef fieldRef() {
        return fieldRef;
    }

    @JsonProperty("fieldId")
    public int fieldId() {
        return fieldId;
    }

    private RowType elementType() {
        return (RowType) ((ArrayType) fieldRef.type()).getElementType();
    }

    private void initialize() {
        RowType element = elementType();
        checkArgument(element.containsField(fieldId), "Unknown array child field id %s", fieldId);
        int position = element.getFieldIndexByFieldId(fieldId);
        DataType childType = element.getTypeAt(position);
        outputType = new ArrayType(fieldRef.type().isNullable(), childType.nullable());
        elementFieldCount = element.getFieldCount();
        fieldGetter = InternalRowUtils.createNullCheckingFieldGetter(childType, position);
    }

    private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
        in.defaultReadObject();
        initialize();
    }

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public List<Object> inputs() {
        return Collections.singletonList(fieldRef);
    }

    @Override
    public DataType outputType() {
        return outputType;
    }

    @Override
    public Object transform(InternalRow row) {
        if (row.isNullAt(fieldRef.index())) {
            return null;
        }
        InternalArray array = row.getArray(fieldRef.index());
        Object[] values = new Object[array.size()];
        for (int i = 0; i < values.length; i++) {
            if (!array.isNullAt(i)) {
                InternalRow child = array.getRow(i, elementFieldCount);
                values[i] = fieldGetter.getFieldOrNull(child);
            }
        }
        return new GenericArray(values);
    }

    @Override
    public Transform copyWithNewInputs(List<Object> inputs) {
        checkArgument(
                inputs.size() == 1 && inputs.get(0) instanceof FieldRef,
                "Expected one field reference");
        return new ArrayFieldTransform((FieldRef) inputs.get(0), fieldId);
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof ArrayFieldTransform)) {
            return false;
        }
        ArrayFieldTransform that = (ArrayFieldTransform) other;
        return fieldId == that.fieldId && fieldRef.equals(that.fieldRef);
    }

    @Override
    public String toString() {
        return NAME + "(" + fieldRef.name() + ", fieldId=" + fieldId + ")";
    }

    @Override
    public int hashCode() {
        return Objects.hash(fieldRef, fieldId);
    }
}
