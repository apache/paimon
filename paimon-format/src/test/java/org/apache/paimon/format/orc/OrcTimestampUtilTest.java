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

package org.apache.paimon.format.orc;

import org.apache.paimon.data.Timestamp;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Unit tests for {@link OrcTimestampUtil}. */
public class OrcTimestampUtilTest {

    @Test
    public void testLegacyEncodedMinusOneMillisecond() {
        Timestamp expected = Timestamp.fromEpochMillis(-1, 999_999);
        java.sql.Timestamp sql = OrcTimestampUtil.toSqlTimestamp(expected);
        long encoded = (sql.getTime() * 1_000_000) + (sql.getNanos() % 1_000_000);
        assertThat(OrcTimestampUtil.fromLegacyLongEncoding(encoded)).isEqualTo(expected);
    }

    @Test
    public void testFromOrcVectorStockEpochAmbiguityUsesStockInterpretation() {
        assertThat(OrcTimestampUtil.fromOrcVector(999, 999_000_000, false))
                .isEqualTo(Timestamp.fromEpochMillis(999, 0));
        assertThat(OrcTimestampUtil.fromOrcVector(999, 999_999_000, false))
                .isEqualTo(Timestamp.fromEpochMillis(999, 999_000));
        assertThat(OrcTimestampUtil.fromOrcVector(999, 999_999_999, false))
                .isEqualTo(Timestamp.fromEpochMillis(999, 999_999));
    }

    @Test
    public void testFromOrcVectorMarkedWriterLegacyMinusOneMillisecond() {
        Timestamp expected = Timestamp.fromEpochMillis(-1, 999_999);
        assertThat(OrcTimestampUtil.fromOrcVector(-1, 999_999_000, true)).isEqualTo(expected);
        assertThat(OrcTimestampUtil.fromOrcVector(-1, 999_999_999, true)).isEqualTo(expected);
        assertThat(OrcTimestampUtil.fromOrcVector(-1000, 999_000_999, true)).isEqualTo(expected);
    }

    @Test
    public void testStatisticsRepresentationShiftAroundEpochNeighbors() {
        assertThat(OrcTimestampUtil.hasStatisticsRepresentationShift(Timestamp.fromEpochMillis(-1500L)))
                .isTrue();
        assertThat(OrcTimestampUtil.hasStatisticsRepresentationShift(Timestamp.fromEpochMillis(-2000L)))
                .isFalse();
    }

    @Test
    public void testFromOrcVectorShiftedDistinguishesEpochNeighbors() {
        Timestamp minusOne = Timestamp.fromEpochMillis(-1, 999_999);
        Timestamp plus999 = Timestamp.fromEpochMillis(999, 0);
        java.sql.Timestamp shiftedWrite = OrcTimestampUtil.toWriteSqlTimestamp(minusOne);
        assertThat(shiftedWrite).isEqualTo(OrcTimestampUtil.toStatisticsTimestamp(minusOne));

        assertThat(
                        OrcTimestampUtil.fromOrcVector(
                                shiftedWrite.getTime(), shiftedWrite.getNanos(), true))
                .isEqualTo(minusOne);

        java.sql.Timestamp plusSql = OrcTimestampUtil.toWriteSqlTimestamp(plus999);
        assertThat(OrcTimestampUtil.fromOrcVector(plusSql.getTime(), plusSql.getNanos(), true))
                .isEqualTo(plus999);
    }
}
