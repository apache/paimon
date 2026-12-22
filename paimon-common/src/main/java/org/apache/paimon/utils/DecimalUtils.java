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

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;

import java.math.BigDecimal;
import java.math.RoundingMode;

import static org.apache.paimon.data.Decimal.fromBigDecimal;
import static org.apache.paimon.data.Decimal.fromUnscaledLong;

/** Utilities for {@link Decimal}. */
public class DecimalUtils {

    static final int MAX_COMPACT_PRECISION = 18;

    static final long[] POW10 = new long[MAX_COMPACT_PRECISION + 1];

    static {
        POW10[0] = 1;
        for (int i = 1; i < POW10.length; i++) {
            POW10[i] = 10 * POW10[i - 1];
        }
    }

    public static double doubleValue(Decimal decimal) {
        if (decimal.isCompact()) {
            return ((double) decimal.toUnscaledLong()) / POW10[decimal.scale()];
        } else {
            return decimal.toBigDecimal().doubleValue();
        }
    }

    public static Decimal add(Decimal v1, Decimal v2, int precision, int scale) {
        if (v1.isCompact()
                && v2.isCompact()
                && v1.scale() == v2.scale()
                && scale == v1.scale()
                && Decimal.isCompact(precision)) {
            try {
                long ls =
                        Math.addExact(v1.toUnscaledLong(), v2.toUnscaledLong()); // checks overflow
                if (ls < POW10[precision] && ls > -POW10[precision]) {
                    return Decimal.fromUnscaledLong(ls, precision, scale);
                }
            } catch (ArithmeticException e) {
                // overflow, fall through
            }
            // ls is the exact unscaled result at the target scale: beyond the precision
            // bound the BigDecimal path below would return null anyway
            return null;
        }
        BigDecimal bd = v1.toBigDecimal().add(v2.toBigDecimal());
        return fromBigDecimal(bd, precision, scale);
    }

    public static Decimal subtract(Decimal v1, Decimal v2, int precision, int scale) {
        if (v1.isCompact()
                && v2.isCompact()
                && v1.scale() == v2.scale()
                && scale == v1.scale()
                && Decimal.isCompact(precision)) {
            try {
                long ls =
                        Math.subtractExact(
                                v1.toUnscaledLong(), v2.toUnscaledLong()); // checks overflow
                if (ls < POW10[precision] && ls > -POW10[precision]) {
                    return fromUnscaledLong(ls, precision, scale);
                }
            } catch (ArithmeticException e) {
                // overflow, fall through
            }
            // ls is the exact unscaled result at the target scale: beyond the precision
            // bound the BigDecimal path below would return null anyway
            return null;
        }
        BigDecimal bd = v1.toBigDecimal().subtract(v2.toBigDecimal());
        return fromBigDecimal(bd, precision, scale);
    }

    public static long castToIntegral(Decimal dec) {
        BigDecimal bd = dec.toBigDecimal();
        // rounding down. This is consistent with float=>int,
        // and consistent with SQLServer, Spark.
        bd = bd.setScale(0, RoundingMode.DOWN);
        return bd.longValue();
    }

    public static Decimal castToDecimal(Decimal dec, int precision, int scale) {
        return fromBigDecimal(dec.toBigDecimal(), precision, scale);
    }

    public static Decimal castFrom(Decimal dec, int precision, int scale) {
        return fromBigDecimal(dec.toBigDecimal(), precision, scale);
    }

    public static Decimal castFrom(String string, int precision, int scale) {
        BigDecimal value = new BigDecimal(string);
        // Check the exponent before setScale can materialize a very large power of ten.
        long digits = (long) value.precision() - value.scale() + scale;
        if (value.signum() == 0 || digits < 0) {
            return Decimal.zero(precision, scale);
        }
        return digits > precision ? null : fromBigDecimal(value, precision, scale);
    }

    /**
     * Parses a non-null string for a decimal field. Row adapters report nulls separately via
     * isNullAt, so an overflowing value must fail the write instead of returning null.
     */
    public static Decimal parseDecimal(String value, int precision, int scale) {
        Decimal decimal;
        try {
            decimal = castFrom(value, precision, scale);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    String.format("Invalid value for DECIMAL(%d, %d): %s", precision, scale, value),
                    e);
        }
        if (decimal == null) {
            throw new IllegalArgumentException(
                    String.format("Value %s overflows DECIMAL(%d, %d)", value, precision, scale));
        }
        return decimal;
    }

    public static Decimal castFrom(BinaryString string, int precision, int scale) {
        return castFrom(string.toString(), precision, scale);
    }

    public static Decimal castFrom(double val, int p, int s) {
        return fromBigDecimal(BigDecimal.valueOf(val), p, s);
    }

    public static Decimal castFrom(long val, int p, int s) {
        return fromBigDecimal(BigDecimal.valueOf(val), p, s);
    }

    public static boolean castToBoolean(Decimal dec) {
        return dec.toBigDecimal().compareTo(BigDecimal.ZERO) != 0;
    }
}
