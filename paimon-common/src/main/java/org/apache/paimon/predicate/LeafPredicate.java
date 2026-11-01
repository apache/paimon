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

import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalSerializers;
import org.apache.paimon.data.serializer.ListSerializer;
import org.apache.paimon.data.serializer.NullableSerializer;
import org.apache.paimon.io.DataInputViewStreamWrapper;
import org.apache.paimon.io.DataOutputViewStreamWrapper;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.VectorType;
import org.apache.paimon.utils.StringUtils;
import org.apache.paimon.utils.TypeCheckUtils;

import org.apache.paimon.shade.guava30.com.google.common.collect.Lists;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonGetter;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Leaf node of a {@link Predicate} tree. Compares a field in the row with literals. */
public class LeafPredicate implements Predicate {

    private static final long serialVersionUID = 3L;

    public static final String NAME = "LEAF";

    public static final String FIELD_TRANSFORM = "transform";

    public static final String FIELD_FUNCTION = "function";

    public static final String FIELD_LITERALS = "literals";

    @JsonProperty(FIELD_TRANSFORM)
    private final Transform transform;

    @JsonProperty(FIELD_FUNCTION)
    private final LeafFunction function;

    private transient List<Object> literals;

    public LeafPredicate(
            LeafFunction function,
            DataType type,
            int fieldIndex,
            String fieldName,
            List<Object> literals) {
        this(new FieldTransform(new FieldRef(fieldIndex, fieldName, type)), function, literals);
    }

    public LeafPredicate(Transform transform, LeafFunction function, List<Object> literals) {
        this.transform = transform;
        this.function = function;
        if (transform instanceof ArrayFieldTransform) {
            DataType literalType = function.literalType(transform.outputType());
            validateArrayFieldMembership(function, literalType);
            this.literals = literals == null ? null : new ArrayList<>(literals.size());
            if (literals != null) {
                for (Object literal : literals) {
                    this.literals.add(
                            PredicateBuilder.normalizeArrayFieldLiteral(literalType, literal));
                }
            }
        } else {
            this.literals = literals;
        }
    }

    public static LeafPredicate of(
            Transform transform, LeafFunction function, List<Object> literals) {
        return new LeafPredicate(transform, function, literals);
    }

    @JsonCreator
    protected static LeafPredicate fromJson(
            @JsonProperty(FIELD_TRANSFORM) Transform transform,
            @JsonProperty(FIELD_FUNCTION) LeafFunction function,
            @JsonProperty(FIELD_LITERALS) List<Object> literals) {
        DataType literalType = function.literalType(transform.outputType());
        if (transform instanceof ArrayFieldTransform) {
            validateArrayFieldMembership(function, literalType);
        }
        List<Object> convertedLiterals;
        if (transform instanceof ArrayFieldTransform && literals != null) {
            convertedLiterals = new ArrayList<>(literals.size());
            for (Object literal : literals) {
                try {
                    convertedLiterals.add(deserializeArrayFieldLiteral(literalType, literal));
                } catch (ArithmeticException e) {
                    throw new IllegalArgumentException(
                            "ARRAY_FIELD JSON literal is out of range for " + literalType, e);
                }
            }
        } else {
            convertedLiterals = deserializeLiterals(literalType, literals);
        }
        return new LeafPredicate(transform, function, convertedLiterals);
    }

    private static void validateArrayFieldMembership(LeafFunction function, DataType literalType) {
        if (function instanceof ArrayContains
                || function instanceof ArraysOverlap
                || function instanceof ArrayContainsAll) {
            checkArgument(
                    TypeCheckUtils.isComparable(literalType),
                    "Array field membership requires a scalar child, got %s",
                    literalType);
        }
    }

    /** Rebinds the inputs of the transform. Literals must already match the target type. */
    public LeafPredicate copyWithNewInputs(List<Object> newInputs) {
        return new LeafPredicate(transform.copyWithNewInputs(newInputs), function, literals);
    }

    @JsonGetter(FIELD_TRANSFORM)
    public Transform transform() {
        return transform;
    }

    @JsonGetter(FIELD_FUNCTION)
    public LeafFunction function() {
        return function;
    }

    @JsonGetter(FIELD_LITERALS)
    public List<Object> literalsForJson() {
        List<Object> serialized =
                serializeLiterals(function.literalType(transform.outputType()), literals);
        if (transform instanceof ArrayFieldTransform && serialized != null) {
            serialized.replaceAll(
                    literal ->
                            literal instanceof Float || literal instanceof Double
                                    ? literal.toString()
                                    : literal);
        }
        return serialized;
    }

    public List<String> fieldNames() {
        List<String> names = new ArrayList<>();
        for (Object input : transform.inputs()) {
            if (input instanceof FieldRef) {
                names.add(((FieldRef) input).name());
            }
        }
        return names;
    }

    public Optional<FieldRef> fieldRefOptional() {
        if (transform instanceof FieldTransform) {
            return Optional.of(((FieldTransform) transform).fieldRef());
        }
        return Optional.empty();
    }

    public List<Object> literals() {
        return literals;
    }

    @Override
    public boolean test(InternalRow row) {
        Object value = transform.transform(row);
        return function.test(transform.outputType(), value, literals);
    }

    @Override
    public boolean test(
            long rowCount, InternalRow minValues, InternalRow maxValues, InternalArray nullCounts) {
        FieldRef fieldRef;
        if (transform instanceof FieldTransform) {
            fieldRef = ((FieldTransform) transform).fieldRef();
        } else if (transform instanceof YearTransform) {
            // YEAR never decreases as its field grows and keeps nulls, so every row of the file
            // falls into [YEAR(min), YEAR(max)] and the null count is the one of the field
            fieldRef = ((YearTransform) transform).fieldRef();
        } else {
            return !(function instanceof AlwaysFalse);
        }
        int index = fieldRef.index();
        DataType type = transform.outputType();

        Long nullCount =
                nullCounts.size() <= index || nullCounts.isNullAt(index)
                        ? null
                        : nullCounts.getLong(index);
        // Vector columns have no min/max. Their top-level null count is sufficient.
        if (type instanceof VectorType
                && (function instanceof IsNull || function instanceof IsNotNull)) {
            return nullCount == null
                    || nullCount < 0
                    || nullCount > rowCount
                    || function.test(type, rowCount, null, null, nullCount, literals);
        }

        Object min = transform.transform(minValues);
        Object max = transform.transform(maxValues);
        if (nullCount == null || rowCount != nullCount) {
            // missing null counts
            // not all null
            // min or max is null
            // unknown stats
            if (min == null || max == null) {
                return true;
            }
        }
        return function.test(type, rowCount, min, max, nullCount, literals);
    }

    @Override
    public Optional<Predicate> negate() {
        return function.negate().map(neg -> new LeafPredicate(transform, neg, literals));
    }

    @Override
    public <T> T visit(PredicateVisitor<T> visitor) {
        return visitor.visit(this);
    }

    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        LeafPredicate that = (LeafPredicate) o;
        return Objects.equals(transform, that.transform)
                && Objects.equals(function, that.function)
                && literalsEqual(that.literals);
    }

    private boolean literalsEqual(List<Object> other) {
        if (literals == other) {
            return true;
        }
        if (literals == null || other == null || literals.size() != other.size()) {
            return false;
        }
        Iterator<Object> otherValues = other.iterator();
        for (Object value : literals) {
            Object otherValue = otherValues.next();
            if (value instanceof byte[] && otherValue instanceof byte[]) {
                if (!Arrays.equals((byte[]) value, (byte[]) otherValue)) {
                    return false;
                }
            } else if (!Objects.equals(value, otherValue)) {
                return false;
            }
        }
        return true;
    }

    @Override
    public int hashCode() {
        int literalsHash = 0;
        if (literals != null) {
            literalsHash = 1;
            for (Object value : literals) {
                literalsHash =
                        31 * literalsHash
                                + (value instanceof byte[]
                                        ? Arrays.hashCode((byte[]) value)
                                        : Objects.hashCode(value));
            }
        }
        return Objects.hash(transform, function, literalsHash);
    }

    @Override
    public String toString() {
        String literalsStr;
        int literalsSize = literals == null ? 0 : literals.size();
        if (literalsSize == 0) {
            literalsStr = "";
        } else if (literalsSize == 1) {
            literalsStr = Objects.toString(literalForDisplay(literals.get(0)));
        } else {
            literalsStr =
                    StringUtils.truncatedString(
                            Lists.transform(literals, LeafPredicate::literalForDisplay),
                            "[",
                            ", ",
                            "]");
        }
        return literalsStr.isEmpty()
                ? function + "(" + transform + ")"
                : function + "(" + transform + ", " + literalsStr + ")";
    }

    private static Object literalForDisplay(Object value) {
        return value instanceof byte[] ? Arrays.toString((byte[]) value) : value;
    }

    private ListSerializer<Object> literalsSerializer() {
        return new ListSerializer<>(
                NullableSerializer.wrapIfNullIsNotSupported(
                        InternalSerializers.create(function.literalType(transform.outputType()))));
    }

    private void writeObject(ObjectOutputStream out) throws IOException {
        out.defaultWriteObject();
        literalsSerializer().serialize(literals, new DataOutputViewStreamWrapper(out));
    }

    private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
        in.defaultReadObject();
        literals = literalsSerializer().deserialize(new DataInputViewStreamWrapper(in));
    }

    // ====================== Deprecated methods ===============================
    // ================ Will be removed in Next Version ========================

    /** Use {@link #fieldRefOptional()} instead. */
    @Deprecated
    public DataType type() {
        return fieldRef().type();
    }

    /** Use {@link #fieldRefOptional()} instead. */
    @Deprecated
    public int index() {
        return fieldRef().index();
    }

    /** Use {@link #fieldRefOptional()} instead. */
    @Deprecated
    public String fieldName() {
        return fieldRef().name();
    }

    /** Use {@link #fieldRefOptional()} instead. */
    @Deprecated
    public FieldRef fieldRef() {
        //noinspection OptionalGetWithoutIsPresent
        return fieldRefOptional().get();
    }

    /** Use {@link #fieldRefOptional()} instead. */
    @Deprecated
    public LeafPredicate copyWithNewIndex(int fieldIndex) {
        return new LeafPredicate(function, type(), fieldIndex, fieldName(), literals);
    }

    protected static List<Object> serializeLiterals(DataType type, List<Object> literals) {
        if (literals == null) {
            return null;
        }
        List<Object> serialized = new ArrayList<>(literals.size());
        for (Object lit : literals) {
            serialized.add(
                    isBinary(type)
                            ? (lit == null
                                    ? null
                                    : Base64.getEncoder().encodeToString((byte[]) lit))
                            : toJsonFriendly(PredicateBuilder.convertToJavaObject(type, lit)));
        }
        return serialized;
    }

    /**
     * Temporal and decimal literals are carried as strings: reading the JSON back into the untyped
     * literal list materializes Jackson's JavaTimeModule array/number forms as {@code List}/{@code
     * Double}, which {@link PredicateBuilder#convertJavaObject} rejects, and the double
     * materialization of a decimal is lossy beyond ~15 significant digits.
     */
    private static Object toJsonFriendly(Object literal) {
        if (literal instanceof LocalDate
                || literal instanceof LocalTime
                || literal instanceof LocalDateTime
                || literal instanceof Instant) {
            return literal.toString();
        }
        if (literal instanceof BigDecimal) {
            return ((BigDecimal) literal).toPlainString();
        }
        return literal;
    }

    protected static List<Object> deserializeLiterals(DataType type, List<Object> literals) {
        if (literals == null) {
            return null;
        }
        List<Object> converted = new ArrayList<>(literals.size());
        for (Object literal : literals) {
            if (literal instanceof DataType) {
                converted.add(literal);
                continue;
            }
            if (isBinary(type)) {
                checkArgument(
                        literal == null || literal instanceof String,
                        "Binary JSON literal must be a Base64 string");
                converted.add(
                        literal == null ? null : Base64.getDecoder().decode((String) literal));
            } else {
                converted.add(
                        PredicateBuilder.convertJavaObject(type, parseJsonLiteral(type, literal)));
            }
        }
        return converted;
    }

    private static Object deserializeArrayFieldLiteral(DataType type, Object literal) {
        if (literal == null) {
            return null;
        }
        switch (type.getTypeRoot()) {
            case BOOLEAN:
                checkArgument(
                        literal instanceof Boolean,
                        "ARRAY_FIELD Boolean JSON literal must be a boolean");
                break;
            case CHAR:
            case VARCHAR:
                checkArgument(
                        literal instanceof String,
                        "ARRAY_FIELD character JSON literal must be a string");
                break;
            case DECIMAL:
                checkArgument(
                        literal instanceof String,
                        "ARRAY_FIELD Decimal JSON literal must be a string");
                return PredicateBuilder.normalizeArrayFieldDecimal(
                        (DecimalType) type, new BigDecimal((String) literal));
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
                        "ARRAY_FIELD integer JSON literal must be an integer token");
                BigDecimal integer = new BigDecimal(literal.toString());
                switch (type.getTypeRoot()) {
                    case TINYINT:
                        return integer.byteValueExact();
                    case SMALLINT:
                        return integer.shortValueExact();
                    case INTEGER:
                        return integer.intValueExact();
                    default:
                        return integer.longValueExact();
                }
            case FLOAT:
            case DOUBLE:
                checkArgument(
                        literal instanceof String,
                        "ARRAY_FIELD floating-point JSON literal must be a string");
                String text = (String) literal;
                Object floating = parseJsonLiteral(type, text);
                if (!text.equals("NaN") && !text.equals("Infinity") && !text.equals("-Infinity")) {
                    BigDecimal decimal = new BigDecimal(text);
                    double value = ((Number) floating).doubleValue();
                    checkArgument(
                            Double.isFinite(value) && (value != 0 || decimal.signum() == 0),
                            "ARRAY_FIELD floating-point JSON literal is out of range");
                }
                return floating;
            case TIME_WITHOUT_TIME_ZONE:
                checkArgument(
                        literal instanceof String,
                        "ARRAY_FIELD temporal JSON literal must be a string");
                LocalTime time = (LocalTime) parseJsonLiteral(type, literal);
                checkArgument(
                        time.getNano() % 1_000_000 == 0,
                        "ARRAY_FIELD TIME JSON literal must have millisecond precision");
                return PredicateBuilder.convertJavaObject(type, time);
            case DATE:
                checkArgument(
                        literal instanceof String,
                        "ARRAY_FIELD temporal JSON literal must be a string");
                return Math.toIntExact(((LocalDate) parseJsonLiteral(type, literal)).toEpochDay());
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                checkArgument(
                        literal instanceof String,
                        "ARRAY_FIELD temporal JSON literal must be a string");
                // Check the epoch range before Timestamp's millisecond conversion can overflow.
                LocalDateTime timestamp = (LocalDateTime) parseJsonLiteral(type, literal);
                timestamp.toInstant(ZoneOffset.UTC).toEpochMilli();
                return PredicateBuilder.normalizeArrayFieldLiteral(
                        type, PredicateBuilder.convertJavaObject(type, timestamp));
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                checkArgument(
                        literal instanceof String,
                        "ARRAY_FIELD temporal JSON literal must be a string");
                Instant instant = (Instant) parseJsonLiteral(type, literal);
                instant.toEpochMilli();
                return PredicateBuilder.normalizeArrayFieldLiteral(
                        type, PredicateBuilder.convertJavaObject(type, instant));
            default:
                break;
        }
        return PredicateBuilder.normalizeArrayFieldLiteral(
                type, deserializeLiterals(type, Collections.singletonList(literal)).get(0));
    }

    private static boolean isBinary(DataType type) {
        switch (type.getTypeRoot()) {
            case BINARY:
            case VARBINARY:
                return true;
            default:
                return false;
        }
    }

    /**
     * Converts a literal materialized from JSON back into the object {@link
     * PredicateBuilder#convertJavaObject} accepts, undoing {@link #toJsonFriendly}. Anything else
     * is returned unchanged so that convertJavaObject reports it.
     */
    private static Object parseJsonLiteral(DataType type, Object literal) {
        if (!(literal instanceof String)) {
            return literal;
        }
        String text = (String) literal;
        switch (type.getTypeRoot()) {
            case DATE:
                return LocalDate.parse(text);
            case TIME_WITHOUT_TIME_ZONE:
                return LocalTime.parse(text);
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                return LocalDateTime.parse(text);
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return Instant.parse(text);
            case DECIMAL:
                return new BigDecimal(text);
            case FLOAT:
                return Float.valueOf(text);
            case DOUBLE:
                return Double.valueOf(text);
            default:
                return literal;
        }
    }
}
