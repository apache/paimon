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
    public void testFromOrcVectorMinusOneMillisecond() {
        Timestamp expected = Timestamp.fromEpochMillis(-1, 999_999);
        Timestamp from999 = OrcTimestampUtil.fromOrcVector(999, 999_000_000);
        assertThat(from999.getMillisecond()).isEqualTo(-1);
        assertThat(from999.getNanoOfMillisecond()).isEqualTo(999_999);
        assertThat(from999).isEqualTo(expected);
        assertThat(OrcTimestampUtil.fromOrcVector(-1, 999_999_000)).isEqualTo(expected);
        assertThat(OrcTimestampUtil.fromOrcVector(-1, 999_999_999)).isEqualTo(expected);
        assertThat(OrcTimestampUtil.fromOrcVector(-1000, 999_000_999)).isEqualTo(expected);
    }
}
