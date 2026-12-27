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

package org.apache.paimon.data;

import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.apache.paimon.utils.DecimalUtils.add;
import static org.apache.paimon.utils.DecimalUtils.castFrom;
import static org.apache.paimon.utils.DecimalUtils.castToBoolean;
import static org.apache.paimon.utils.DecimalUtils.castToDecimal;
import static org.apache.paimon.utils.DecimalUtils.castToIntegral;
import static org.apache.paimon.utils.DecimalUtils.doubleValue;
import static org.apache.paimon.utils.DecimalUtils.parseDecimal;
import static org.apache.paimon.utils.DecimalUtils.subtract;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link Decimal}. */
public class DecimalTest {

    @Test
    public void testParseDecimal() {
        assertThat(parseDecimal("-1.235", 39, 2).toString()).isEqualTo("-1.24");
        assertThat(parseDecimal("1E-76", 76, 76).toBigDecimal()).isEqualTo(new BigDecimal("1E-76"));
        assertThat(parseDecimal("5E-77", 76, 76).toBigDecimal()).isEqualTo(new BigDecimal("1E-76"));
        assertThat(parseDecimal("1E-1000", 76, 38).toBigDecimal()).isZero();
        assertThatThrownBy(() -> parseDecimal("1E1000", 76, 38))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("overflows DECIMAL(76, 38)");
        assertThatThrownBy(() -> parseDecimal("invalid", 76, 38))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid value for DECIMAL(76, 38)");
        String roundsToTen = "9.999999999999999999999999999999999999999";
        assertThatThrownBy(() -> parseDecimal(roundsToTen, 39, 38))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("overflows DECIMAL(39, 38)");
    }

    @Test
    public void testPrecisionBoundaries() {
        assertThat(DataTypes.DECIMAL(18, 0).defaultSize()).isEqualTo(8);
        assertThat(DataTypes.DECIMAL(19, 0).defaultSize()).isEqualTo(16);
        assertThat(DataTypes.DECIMAL(38, 0).defaultSize()).isEqualTo(16);
        assertThat(DataTypes.DECIMAL(39, 0).defaultSize()).isEqualTo(32);
        assertThat(DataTypes.DECIMAL(76, 38).asSQLString()).isEqualTo("DECIMAL(76, 38)");
        assertThat(DataTypes.DECIMAL(76, 76).defaultSize()).isEqualTo(32);
        assertThatThrownBy(() -> DataTypes.DECIMAL(77, 38))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DataTypes.DECIMAL(76, 77))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(Decimal.fromBigDecimal(BigDecimal.TEN.pow(38), 76, 38)).isNull();
    }

    @SuppressWarnings("ConstantConditions")
    @Test
    public void testNormal() {
        BigDecimal bigDecimal1 = new BigDecimal("13145678.90123");
        BigDecimal bigDecimal2 = new BigDecimal("1234567890.0987654321");
        // fromUnscaledBytes
        assertThat(Decimal.fromUnscaledBytes(bigDecimal1.unscaledValue().toByteArray(), 15, 5))
                .isEqualTo(Decimal.fromBigDecimal(bigDecimal1, 15, 5));
        assertThat(Decimal.fromUnscaledBytes(bigDecimal2.unscaledValue().toByteArray(), 23, 10))
                .isEqualTo(Decimal.fromBigDecimal(bigDecimal2, 23, 10));
        // toUnscaledBytes
        assertThat(
                        Decimal.fromUnscaledBytes(bigDecimal1.unscaledValue().toByteArray(), 15, 5)
                                .toUnscaledBytes())
                .isEqualTo(bigDecimal1.unscaledValue().toByteArray());
        assertThat(
                        Decimal.fromUnscaledBytes(bigDecimal2.unscaledValue().toByteArray(), 23, 10)
                                .toUnscaledBytes())
                .isEqualTo(bigDecimal2.unscaledValue().toByteArray());

        Decimal decimal1 = Decimal.fromUnscaledLong(10, 5, 0);
        Decimal decimal2 = Decimal.fromUnscaledLong(15, 5, 0);
        assertThat(Decimal.fromBigDecimal(new BigDecimal(10), 5, 0).hashCode())
                .isEqualTo(decimal1.hashCode());
        assertThat(decimal1.copy()).isEqualTo(decimal1);
        assertThat(Decimal.fromUnscaledLong(decimal1.toUnscaledLong(), 5, 0)).isEqualTo(decimal1);
        assertThat(Decimal.fromUnscaledBytes(decimal1.toUnscaledBytes(), 5, 0)).isEqualTo(decimal1);
        assertThat(decimal1.compareTo(decimal2)).isLessThan(0);
        assertThat(doubleValue(castFrom(10.5, 5, 1))).isEqualTo(10.5);
        assertThat(add(decimal1, decimal2, 5, 0).toUnscaledLong()).isEqualTo(25);
        assertThat(castToIntegral(decimal1)).isEqualTo(10);
        assertThat(castToBoolean(decimal1)).isTrue();

        assertThat(Decimal.fromBigDecimal(new BigDecimal(Long.MAX_VALUE), 5, 0)).isNull();
        assertThat(Decimal.zero(5, 2).toBigDecimal().intValue()).isEqualTo(0);
        assertThat(Decimal.zero(20, 2).toBigDecimal().intValue()).isEqualTo(0);

        assertThat(castToDecimal(castFrom(5.0, 10, 1), 10, 2).toString()).isEqualTo("5.00");

        assertThat(castToIntegral(castFrom(5, 5, 0))).isEqualTo(5);
        assertThat(castToIntegral(castFrom("5", 5, 0))).isEqualTo(5);

        Decimal newDecimal = castFrom(castFrom(10, 5, 2), 10, 4);
        assertThat(newDecimal.precision()).isEqualTo(10);
        assertThat(newDecimal.scale()).isEqualTo(4);
    }

    @SuppressWarnings("ConstantConditions")
    @Test
    public void testNotCompact() {
        Decimal decimal1 = Decimal.fromBigDecimal(new BigDecimal(10), 20, 0);
        Decimal decimal2 = Decimal.fromBigDecimal(new BigDecimal(15), 20, 0);
        assertThat(Decimal.fromBigDecimal(new BigDecimal(10), 20, 0).hashCode())
                .isEqualTo(decimal1.hashCode());
        assertThat(decimal1.copy()).isEqualTo(decimal1);
        assertThat(Decimal.fromBigDecimal(decimal1.toBigDecimal(), 20, 0)).isEqualTo(decimal1);
        assertThat(Decimal.fromUnscaledBytes(decimal1.toUnscaledBytes(), 20, 0))
                .isEqualTo(decimal1);
        assertThat(decimal1.compareTo(decimal2)).isLessThan(0);
        assertThat(doubleValue(castFrom(10.5, 20, 1))).isEqualTo(10.5);
        assertThat(add(decimal1, decimal2, 20, 0).toBigDecimal().longValue()).isEqualTo(25);
        assertThat(castToIntegral(decimal1)).isEqualTo(10);
        assertThat(castToBoolean(decimal1)).isTrue();

        assertThat(Decimal.fromBigDecimal(new BigDecimal(Long.MAX_VALUE), 5, 0)).isNull();
        assertThat(Decimal.zero(20, 2).toBigDecimal().intValue()).isEqualTo(0);
        assertThat(Decimal.zero(20, 2).toBigDecimal().intValue()).isEqualTo(0);

        Decimal decimal3 = Decimal.fromBigDecimal(new BigDecimal(10), 18, 0);
        Decimal decimal4 = Decimal.fromBigDecimal(new BigDecimal(15), 18, 0);
    }

    @Test
    public void testAddSubtractPrecisionOverflow() {
        // compact fast path: the unscaled result exceeds the declared precision
        Decimal max = Decimal.fromUnscaledLong(99999, 5, 0);
        Decimal one = Decimal.fromUnscaledLong(1, 5, 0);
        assertThat(add(max, one, 5, 0)).isNull();
        assertThat(subtract(Decimal.fromUnscaledLong(-99999, 5, 0), one, 5, 0)).isNull();
        assertThat(add(max, Decimal.fromUnscaledLong(-1, 5, 0), 5, 0).toUnscaledLong())
                .isEqualTo(99998);

        // compact fast path with a non-zero scale: the bound stays 10^precision, not
        // 10^(precision + scale)
        Decimal scaledMax = Decimal.fromBigDecimal(new BigDecimal("999.99"), 5, 2);
        Decimal scaledOne = Decimal.fromBigDecimal(new BigDecimal("0.01"), 5, 2);
        assertThat(add(scaledMax, scaledOne, 5, 2)).isNull();
        assertThat(
                        subtract(
                                Decimal.fromBigDecimal(new BigDecimal("-999.99"), 5, 2),
                                scaledOne,
                                5,
                                2))
                .isNull();
        assertThat(
                        add(scaledMax, Decimal.fromBigDecimal(new BigDecimal("-0.01"), 5, 2), 5, 2)
                                .toUnscaledLong())
                .isEqualTo(99998L);

        // non-compact path: fromBigDecimal returns null when precision overflows
        Decimal bigMax =
                Decimal.fromBigDecimal(
                        new BigDecimal("999999999999999999999999999999999999.99"), 38, 2);
        Decimal bigOne = Decimal.fromBigDecimal(new BigDecimal("1"), 38, 2);
        assertThat(add(bigMax, bigOne, 38, 2)).isNull();
        assertThat(subtract(bigMax, Decimal.fromBigDecimal(new BigDecimal("-2"), 38, 2), 38, 2))
                .isNull();

        // a target scale different from the operands' scale must rescale via BigDecimal,
        // not reuse the compact unscaled value under a new scale
        Decimal d10 = Decimal.fromUnscaledLong(10, 5, 0);
        Decimal d15 = Decimal.fromUnscaledLong(15, 5, 0);
        assertThat(add(d10, d15, 5, 2))
                .isEqualTo(Decimal.fromBigDecimal(new BigDecimal("25.00"), 5, 2));
        assertThat(subtract(d10, d15, 5, 2))
                .isEqualTo(Decimal.fromBigDecimal(new BigDecimal("-5.00"), 5, 2));
    }

    @Test
    public void testToString() {
        String val = "0.0000000000000000001";
        assertThat(castFrom(val, 39, val.length() - 2).toString()).isEqualTo(val);
        val = "123456789012345678901234567890123456789";
        assertThat(castFrom(val, 39, 0).toString()).isEqualTo(val);
    }
}
