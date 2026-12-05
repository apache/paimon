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

import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.TimestampType;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static org.apache.paimon.predicate.CompareUtils.compareLiteral;
import static org.apache.paimon.utils.InternalRowUtils.get;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Tests equality on a direct field of any non-null array element. */
public class ArrayFieldContains extends LeafBinaryFunction {

    public static final String PREFIX = "ARRAY_FIELD_CONTAINS:";
    private final int fieldId;

    public ArrayFieldContains(int fieldId) {
        this.fieldId = fieldId;
    }

    public int fieldId() {
        return fieldId;
    }

    public static RowType elementType(DataType type) {
        checkArgument(type instanceof ArrayType, "Expected ARRAY<ROW>, got %s", type);
        DataType element = ((ArrayType) type).getElementType();
        checkArgument(element instanceof RowType, "Expected ARRAY<ROW>, got %s", type);
        return (RowType) element;
    }

    @Override
    public List<Object> deserializeLiterals(DataType fieldType, List<Object> literals) {
        DataType type = literalType(fieldType);
        checkArgument(literals != null && literals.size() == 1, "Expected one array-field literal");
        Object literal = literals.get(0);
        if (literal == null) {
            return literals;
        }
        // Check before generic conversion can truncate or overflow the original value.
        switch (type.getTypeRoot()) {
            case TINYINT:
            case SMALLINT:
            case INTEGER:
            case BIGINT:
                checkArgument(
                        literal instanceof Byte
                                || literal instanceof Short
                                || literal instanceof Integer
                                || literal instanceof Long
                                || literal instanceof BigInteger,
                        "Array-field JSON literal cannot be represented exactly: %s",
                        literal);
                BigDecimal integer = new BigDecimal(literal.toString());
                try {
                    switch (type.getTypeRoot()) {
                        case TINYINT:
                            return Collections.singletonList(integer.byteValueExact());
                        case SMALLINT:
                            return Collections.singletonList(integer.shortValueExact());
                        case INTEGER:
                            return Collections.singletonList(integer.intValueExact());
                        default:
                            return Collections.singletonList(integer.longValueExact());
                    }
                } catch (ArithmeticException e) {
                    throw new IllegalArgumentException(
                            "Array-field JSON literal cannot be represented exactly: " + literal,
                            e);
                }
            case FLOAT:
            case DOUBLE:
                String text = literal.toString();
                boolean single = type.getTypeRoot() == DataTypeRoot.FLOAT;
                double floating = single ? Float.parseFloat(text) : Double.parseDouble(text);
                boolean special =
                        literal instanceof String
                                && (text.equals("NaN")
                                        || text.equals("Infinity")
                                        || text.equals("-Infinity"));
                checkArgument(
                        special
                                || (Double.isFinite(floating)
                                        && (floating != 0 || new BigDecimal(text).signum() == 0)),
                        "Array-field JSON literal cannot be represented exactly: %s",
                        literal);
                if (single) {
                    return Collections.singletonList((float) floating);
                }
                return Collections.singletonList(floating);
            case DATE:
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                try {
                    if (type.getTypeRoot() == DataTypeRoot.DATE) {
                        return Collections.singletonList(
                                Math.toIntExact(LocalDate.parse((String) literal).toEpochDay()));
                    }
                    Instant instant =
                            type instanceof LocalZonedTimestampType
                                    ? Instant.parse((String) literal)
                                    : LocalDateTime.parse((String) literal)
                                            .toInstant(ZoneOffset.UTC);
                    return Collections.singletonList(
                            Timestamp.fromEpochMillis(
                                    instant.toEpochMilli(), instant.getNano() % 1_000_000));
                } catch (ArithmeticException e) {
                    throw new IllegalArgumentException(
                            "Array-field JSON literal cannot be represented exactly: " + literal,
                            e);
                }
            case TIME_WITHOUT_TIME_ZONE:
                long nanos = LocalTime.parse((String) literal).toNanoOfDay();
                checkArgument(
                        nanos % 1_000_000 == 0,
                        "Array-field JSON literal cannot be represented exactly: %s",
                        literal);
                return Collections.singletonList((int) (nanos / 1_000_000));
            default:
                break;
        }
        if (!(type instanceof DecimalType)) {
            return super.deserializeLiterals(fieldType, literals);
        }
        checkArgument(
                literal == null || literal instanceof String,
                "Decimal JSON literal must be a string (or null)");
        // Validate the original decimal before the generic converter can round it.
        return Collections.singletonList(
                literal == null
                        ? null
                        : normalizeDecimal((DecimalType) type, new BigDecimal((String) literal)));
    }

    private static Decimal normalizeDecimal(DecimalType type, BigDecimal literal) {
        Decimal normalized = Decimal.fromBigDecimal(literal, type.getPrecision(), type.getScale());
        return normalized != null && literal.compareTo(normalized.toBigDecimal()) == 0
                ? normalized
                : null;
    }

    @Override
    public List<Object> normalizeLiterals(DataType fieldType, List<Object> literals) {
        checkArgument(literals.size() == 1, "Expected one array-field literal");
        Object literal = literals.get(0);
        if (literal == null) {
            return literals;
        }
        DataType type = literalType(fieldType);
        Object normalized = literal;
        if (type instanceof DecimalType) {
            DecimalType decimalType = (DecimalType) type;
            normalized = normalizeDecimal(decimalType, ((Decimal) literal).toBigDecimal());
        } else if ((type instanceof TimestampType || type instanceof LocalZonedTimestampType)
                && Timestamp.isCompact(DataTypeChecks.getPrecision(type))
                && ((Timestamp) literal).getNanoOfMillisecond() != 0) {
            normalized = null;
        }
        // Null means no match; never round an unrepresentable equality to another value.
        return Collections.singletonList(normalized);
    }

    @Override
    public DataType literalType(DataType fieldType) {
        return elementType(fieldType).getField(fieldId).type();
    }

    @Override
    public boolean test(DataType type, Object field, Object literal) {
        if (field == null || literal == null) {
            return false;
        }
        RowType rowType = elementType(type);
        DataField child = rowType.getField(fieldId);
        int position = rowType.getFieldIndexByFieldId(fieldId);
        InternalArray array = (InternalArray) field;
        for (int i = 0; i < array.size(); i++) {
            if (!array.isNullAt(i)) {
                InternalRow row = array.getRow(i, rowType.getFieldCount());
                Object value = get(row, position, child.type());
                if (value != null && compareLiteral(child.type(), literal, value) == 0) {
                    return true;
                }
            }
        }
        return false;
    }

    @Override
    public boolean test(
            DataType type, long rowCount, Object min, Object max, Long nullCount, Object literal) {
        return true;
    }

    @Override
    public Optional<LeafFunction> negate() {
        return Optional.empty();
    }

    @Override
    public <T> T visit(FunctionVisitor<T> visitor, FieldRef fieldRef, List<Object> literals) {
        return visitor.visitArrayFieldContains(fieldRef, fieldId, literals.get(0));
    }

    @Override
    public String toJson() {
        return PREFIX + fieldId;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof ArrayFieldContains
                && fieldId == ((ArrayFieldContains) other).fieldId;
    }

    @Override
    public int hashCode() {
        return 31 * super.hashCode() + fieldId;
    }
}
