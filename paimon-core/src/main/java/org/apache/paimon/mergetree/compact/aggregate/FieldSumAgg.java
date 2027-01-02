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

import org.apache.paimon.data.Decimal;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.utils.DecimalUtils;
import org.apache.paimon.utils.TypeUtils;

import javax.annotation.Nullable;

import java.math.BigDecimal;
import java.util.function.UnaryOperator;

/** Sum aggregate a field of a row. */
public class FieldSumAgg extends FieldAggregator {

    private static final long serialVersionUID = 1L;

    private final boolean failOnOverflow;

    public FieldSumAgg(String name, DataType dataType, boolean failOnOverflow) {
        super(name, dataType);
        this.failOnOverflow = failOnOverflow;
    }

    @Override
    public Object emptyAccumulator() {
        return TypeUtils.castFromString("0", fieldType);
    }

    @Override
    public Object retractionResult(Object accumulator) {
        return negative(accumulator);
    }

    @Override
    public FieldAggregator retractionFirstAggregator() {
        if (getClass() != FieldSumAgg.class) {
            // a subclass may override agg or retract, which the exact sum would bypass
            return this;
        }
        switch (fieldType.getTypeRoot()) {
            case DECIMAL:
                return new ExactSumAgg(this);
            case TINYINT:
            case SMALLINT:
            case INTEGER:
            case BIGINT:
                // an unchecked integer sum wraps around, which gives the exact result modulo the
                // field type, so only a checked sum needs the exact accumulator
                return failOnOverflow ? new ExactSumAgg(this) : this;
            default:
                return this;
        }
    }

    @Override
    public Object agg(Object accumulator, Object inputField) {
        if (accumulator == null || inputField == null) {
            return accumulator == null ? inputField : accumulator;
        }
        Object sum;

        // ordered by type root definition
        switch (fieldType.getTypeRoot()) {
            case DECIMAL:
                Decimal mergeFieldDD = (Decimal) accumulator;
                Decimal inFieldDD = (Decimal) inputField;
                assert mergeFieldDD.scale() == inFieldDD.scale()
                        : "Inconsistent scale of aggregate Decimal!";
                assert mergeFieldDD.precision() == inFieldDD.precision()
                        : "Inconsistent precision of aggregate Decimal!";
                sum =
                        DecimalUtils.add(
                                mergeFieldDD,
                                inFieldDD,
                                mergeFieldDD.precision(),
                                mergeFieldDD.scale());
                // a precision overflow has no wrap-around semantics: with fail-on-overflow the
                // job fails loudly; by default the aggregated value becomes NULL, like product
                if (failOnOverflow && sum == null) {
                    throw new ArithmeticException(
                            String.format(
                                    "Decimal overflow: %s + %s (precision=%d, scale=%d)",
                                    mergeFieldDD.toBigDecimal(),
                                    inFieldDD.toBigDecimal(),
                                    mergeFieldDD.precision(),
                                    mergeFieldDD.scale()));
                }
                break;
            case TINYINT:
                sum = addByte((byte) accumulator, (byte) inputField);
                break;
            case SMALLINT:
                sum = addShort((short) accumulator, (short) inputField);
                break;
            case INTEGER:
                sum = addInt((int) accumulator, (int) inputField);
                break;
            case BIGINT:
                sum = addLong((long) accumulator, (long) inputField);
                break;
            case FLOAT:
                sum = (float) accumulator + (float) inputField;
                break;
            case DOUBLE:
                sum = (double) accumulator + (double) inputField;
                break;
            default:
                String msg =
                        String.format(
                                "type %s not support in %s",
                                fieldType.getTypeRoot().toString(), this.getClass().getName());
                throw new IllegalArgumentException(msg);
        }
        return sum;
    }

    @Override
    public void validateRetract(Object accumulator, Object retractField) {}

    @Override
    public Object retract(Object accumulator, Object inputField) {

        if (accumulator == null || inputField == null) {
            return (accumulator == null ? negative(inputField) : accumulator);
        }
        Object sum;
        switch (fieldType.getTypeRoot()) {
            case DECIMAL:
                Decimal mergeFieldDD = (Decimal) accumulator;
                Decimal inFieldDD = (Decimal) inputField;
                assert mergeFieldDD.scale() == inFieldDD.scale()
                        : "Inconsistent scale of aggregate Decimal!";
                assert mergeFieldDD.precision() == inFieldDD.precision()
                        : "Inconsistent precision of aggregate Decimal!";
                sum =
                        DecimalUtils.subtract(
                                mergeFieldDD,
                                inFieldDD,
                                mergeFieldDD.precision(),
                                mergeFieldDD.scale());
                if (failOnOverflow && sum == null) {
                    throw new ArithmeticException(
                            String.format(
                                    "Decimal overflow: %s - %s (precision=%d, scale=%d)",
                                    mergeFieldDD.toBigDecimal(),
                                    inFieldDD.toBigDecimal(),
                                    mergeFieldDD.precision(),
                                    mergeFieldDD.scale()));
                }
                break;
            case TINYINT:
                sum = subtractByte((byte) accumulator, (byte) inputField);
                break;
            case SMALLINT:
                sum = subtractShort((short) accumulator, (short) inputField);
                break;
            case INTEGER:
                sum = subtractInt((int) accumulator, (int) inputField);
                break;
            case BIGINT:
                sum = subtractLong((long) accumulator, (long) inputField);
                break;
            case FLOAT:
                sum = (float) accumulator - (float) inputField;
                break;
            case DOUBLE:
                sum = (double) accumulator - (double) inputField;
                break;
            default:
                String msg =
                        String.format(
                                "type %s not support in %s",
                                fieldType.getTypeRoot().toString(), this.getClass().getName());
                throw new IllegalArgumentException(msg);
        }
        return sum;
    }

    private Object negative(Object value) {
        if (value == null) {
            return null;
        }
        switch (fieldType.getTypeRoot()) {
            case DECIMAL:
                Decimal decimal = (Decimal) value;
                return Decimal.fromBigDecimal(
                        decimal.toBigDecimal().negate(), decimal.precision(), decimal.scale());
            case TINYINT:
                return negateByte((byte) value);
            case SMALLINT:
                return negateShort((short) value);
            case INTEGER:
                return negateInt((int) value);
            case BIGINT:
                return negateLong((long) value);
            case FLOAT:
                return -((float) value);
            case DOUBLE:
                return -((double) value);
            default:
                String msg =
                        String.format(
                                "type %s not support in %s",
                                fieldType.getTypeRoot().toString(), this.getClass().getName());
                throw new IllegalArgumentException(msg);
        }
    }

    private byte addByte(byte a, byte b) {
        int value = a + b;
        if (failOnOverflow && (value > Byte.MAX_VALUE || value < Byte.MIN_VALUE)) {
            throw new ArithmeticException(
                    String.format("byte overflow: %d + %d = %d", a, b, value));
        }
        return (byte) value;
    }

    private short addShort(short a, short b) {
        int value = a + b;
        if (failOnOverflow && (value > Short.MAX_VALUE || value < Short.MIN_VALUE)) {
            throw new ArithmeticException(
                    String.format("short overflow: %d + %d = %d", a, b, value));
        }
        return (short) value;
    }

    private int addInt(int a, int b) {
        try {
            return failOnOverflow ? Math.addExact(a, b) : a + b;
        } catch (ArithmeticException e) {
            throw new ArithmeticException(String.format("int overflow: %d + %d", a, b));
        }
    }

    private long addLong(long a, long b) {
        try {
            return failOnOverflow ? Math.addExact(a, b) : a + b;
        } catch (ArithmeticException e) {
            throw new ArithmeticException(String.format("long overflow: %d + %d", a, b));
        }
    }

    private byte subtractByte(byte a, byte b) {
        int value = a - b;
        if (failOnOverflow && (value > Byte.MAX_VALUE || value < Byte.MIN_VALUE)) {
            throw new ArithmeticException(
                    String.format("byte overflow: %d - %d = %d", a, b, value));
        }
        return (byte) value;
    }

    private short subtractShort(short a, short b) {
        int value = a - b;
        if (failOnOverflow && (value > Short.MAX_VALUE || value < Short.MIN_VALUE)) {
            throw new ArithmeticException(
                    String.format("short overflow: %d - %d = %d", a, b, value));
        }
        return (short) value;
    }

    private int subtractInt(int a, int b) {
        try {
            return failOnOverflow ? Math.subtractExact(a, b) : a - b;
        } catch (ArithmeticException e) {
            throw new ArithmeticException(String.format("int overflow: %d - %d", a, b));
        }
    }

    private long subtractLong(long a, long b) {
        try {
            return failOnOverflow ? Math.subtractExact(a, b) : a - b;
        } catch (ArithmeticException e) {
            throw new ArithmeticException(String.format("long overflow: %d - %d", a, b));
        }
    }

    private byte negateByte(byte a) {
        int value = -a;
        if (failOnOverflow && (value > Byte.MAX_VALUE || value < Byte.MIN_VALUE)) {
            throw new ArithmeticException(String.format("byte overflow: -%d = %d", a, value));
        }
        return (byte) value;
    }

    private short negateShort(short a) {
        int value = -a;
        if (failOnOverflow && (value > Short.MAX_VALUE || value < Short.MIN_VALUE)) {
            throw new ArithmeticException(String.format("short overflow: -%d = %d", a, value));
        }
        return (short) value;
    }

    private int negateInt(int a) {
        try {
            return failOnOverflow ? Math.negateExact(a) : -a;
        } catch (ArithmeticException e) {
            throw new ArithmeticException(String.format("int overflow: -%d", a));
        }
    }

    private long negateLong(long a) {
        try {
            return failOnOverflow ? Math.negateExact(a) : -a;
        } catch (ArithmeticException e) {
            throw new ArithmeticException(String.format("long overflow: -%d", a));
        }
    }

    /**
     * A sum for a merge that starts with a retraction. It keeps an exact {@link BigDecimal} sum,
     * which starts from the empty accumulator, and the sum that this aggregator computes when the
     * merge is seeded with the first retraction, as before the merge started from the empty
     * accumulator. The result is the exact sum if it fits the field type, and otherwise the seeded
     * sum, including its overflow handling, so that a merge whose result cannot be represented
     * behaves as before.
     */
    private static class ExactSumAgg extends FieldAggregator {

        private static final long serialVersionUID = 1L;

        private final FieldSumAgg sum;

        private ExactSumAgg(FieldSumAgg sum) {
            super(sum.name, sum.fieldType);
            this.sum = sum;
        }

        @Override
        public Object retractionFirstAccumulator(Object accumulator, Object retractField) {
            return new Accumulator(
                    accumulator == null ? null : exact(accumulator), retractField, null);
        }

        @Override
        public Object agg(Object accumulator, Object inputField) {
            return update(accumulator, inputField, false, seeded -> sum.agg(seeded, inputField));
        }

        @Override
        public Object aggReversed(Object accumulator, Object inputField) {
            return update(
                    accumulator, inputField, false, seeded -> sum.aggReversed(seeded, inputField));
        }

        @Override
        public void validateRetract(Object accumulator, Object retractField) {}

        @Override
        public Object retract(Object accumulator, Object retractField) {
            return update(
                    accumulator, retractField, true, seeded -> sum.retract(seeded, retractField));
        }

        @Override
        public Object mergedResult(Object accumulator) {
            Accumulator acc = accumulator(accumulator);
            if (acc.exact == null) {
                return null;
            }
            return fits(acc.exact) ? toFieldType(acc.exact) : seeded(acc);
        }

        @Override
        public Object retractionResult(Object accumulator) {
            Accumulator acc = accumulator(accumulator);
            if (acc.exact == null) {
                return null;
            }
            BigDecimal negated = acc.exact.negate();
            // the seeded sum was emitted without negation
            return fits(negated) ? toFieldType(negated) : seeded(acc);
        }

        private Object seeded(Accumulator acc) {
            if (acc.seededError != null) {
                throw acc.seededError;
            }
            return acc.seeded;
        }

        private Accumulator accumulator(Object accumulator) {
            return accumulator instanceof Accumulator
                    ? (Accumulator) accumulator
                    : new Accumulator(exactOrNull(accumulator), accumulator, null);
        }

        private Accumulator update(
                Object accumulator,
                @Nullable Object inputField,
                boolean retract,
                UnaryOperator<Object> seededSum) {
            Accumulator acc = accumulator(accumulator);
            BigDecimal exact = acc.exact;
            if (inputField != null) {
                BigDecimal input = retract ? exact(inputField).negate() : exact(inputField);
                exact = exact == null ? input : exact.add(input);
            }
            if (acc.seededError != null) {
                return new Accumulator(exact, null, acc.seededError);
            }
            try {
                return new Accumulator(exact, seededSum.apply(acc.seeded), null);
            } catch (ArithmeticException e) {
                // the seeded sum is only emitted if the exact sum does not fit
                return new Accumulator(exact, null, e);
            }
        }

        @Nullable
        private BigDecimal exactOrNull(@Nullable Object value) {
            return value == null ? null : exact(value);
        }

        private BigDecimal exact(Object value) {
            if (value instanceof Decimal) {
                return ((Decimal) value).toBigDecimal();
            }
            return BigDecimal.valueOf(((Number) value).longValue());
        }

        private boolean fits(BigDecimal value) {
            switch (fieldType.getTypeRoot()) {
                case DECIMAL:
                    return Decimal.fromBigDecimal(
                                    value,
                                    DataTypeChecks.getPrecision(fieldType),
                                    DataTypeChecks.getScale(fieldType))
                            != null;
                case TINYINT:
                    return fitsLong(value, Byte.MIN_VALUE, Byte.MAX_VALUE);
                case SMALLINT:
                    return fitsLong(value, Short.MIN_VALUE, Short.MAX_VALUE);
                case INTEGER:
                    return fitsLong(value, Integer.MIN_VALUE, Integer.MAX_VALUE);
                default:
                    return fitsLong(value, Long.MIN_VALUE, Long.MAX_VALUE);
            }
        }

        private static boolean fitsLong(BigDecimal value, long min, long max) {
            return value.compareTo(BigDecimal.valueOf(min)) >= 0
                    && value.compareTo(BigDecimal.valueOf(max)) <= 0;
        }

        private Object toFieldType(BigDecimal value) {
            switch (fieldType.getTypeRoot()) {
                case DECIMAL:
                    return Decimal.fromBigDecimal(
                            value,
                            DataTypeChecks.getPrecision(fieldType),
                            DataTypeChecks.getScale(fieldType));
                case TINYINT:
                    return value.byteValue();
                case SMALLINT:
                    return value.shortValue();
                case INTEGER:
                    return value.intValue();
                default:
                    return value.longValue();
            }
        }
    }

    /** The accumulator of {@link ExactSumAgg}. */
    private static class Accumulator {

        @Nullable private final BigDecimal exact;
        @Nullable private final Object seeded;
        @Nullable private final ArithmeticException seededError;

        private Accumulator(
                @Nullable BigDecimal exact,
                @Nullable Object seeded,
                @Nullable ArithmeticException seededError) {
            this.exact = exact;
            this.seeded = seeded;
            this.seededError = seededError;
        }
    }
}
