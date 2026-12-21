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

package org.apache.paimon.flink.action.cdc.mysql;

import org.apache.paimon.flink.action.cdc.TypeMapping;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link MySqlTypeUtils}. */
public class MySqlTypeUtilsTest {

    @Test
    public void testDateToString() {
        TypeMapping typeMapping = TypeMapping.parse(new String[] {"date-to-string"});

        assertThat(MySqlTypeUtils.toDataType("DATE", null, null, typeMapping))
                .isEqualTo(DataTypes.STRING());

        // date-to-string must not affect DATETIME / TIMESTAMP
        assertThat(MySqlTypeUtils.toDataType("DATETIME", 19, null, typeMapping))
                .isEqualTo(DataTypes.TIMESTAMP(0));
        assertThat(MySqlTypeUtils.toDataType("TIMESTAMP", 26, 6, typeMapping))
                .isEqualTo(DataTypes.TIMESTAMP(6));
    }

    @Test
    public void testTimestampToString() {
        TypeMapping typeMapping = TypeMapping.parse(new String[] {"timestamp-to-string"});

        assertThat(MySqlTypeUtils.toDataType("DATETIME", 19, null, typeMapping))
                .isEqualTo(DataTypes.STRING());
        assertThat(MySqlTypeUtils.toDataType("TIMESTAMP", 26, 6, typeMapping))
                .isEqualTo(DataTypes.STRING());

        // timestamp-to-string must not affect DATE and TIME
        assertThat(MySqlTypeUtils.toDataType("DATE", null, null, typeMapping))
                .isEqualTo(DataTypes.DATE());
        assertThat(MySqlTypeUtils.toDataType("TIME", null, null, typeMapping))
                .isEqualTo(DataTypes.TIME());
    }

    @Test
    public void testOtherTypesNotAffected() {
        TypeMapping typeMapping =
                TypeMapping.parse(new String[] {"date-to-string", "timestamp-to-string"});

        assertThat(MySqlTypeUtils.toDataType("INT", null, null, typeMapping))
                .isEqualTo(DataTypes.INT());
        assertThat(MySqlTypeUtils.toDataType("VARCHAR", 10, null, typeMapping))
                .isEqualTo(DataTypes.VARCHAR(10));
        assertThat(MySqlTypeUtils.toDataType("DECIMAL", 10, 2, typeMapping))
                .isEqualTo(DataTypes.DECIMAL(10, 2));
        assertThat(MySqlTypeUtils.toDataType("TIME", null, null, typeMapping))
                .isEqualTo(DataTypes.TIME());
    }

    @Test
    public void testTemporalTypesWithoutMapping() {
        TypeMapping typeMapping = TypeMapping.defaultMapping();

        assertThat(MySqlTypeUtils.toDataType("DATE", null, null, typeMapping))
                .isEqualTo(DataTypes.DATE());
        assertThat(MySqlTypeUtils.toDataType("DATETIME", 19, null, typeMapping))
                .isEqualTo(DataTypes.TIMESTAMP(0));
        assertThat(MySqlTypeUtils.toDataType("TIMESTAMP", 26, 6, typeMapping))
                .isEqualTo(DataTypes.TIMESTAMP(6));
    }
}
