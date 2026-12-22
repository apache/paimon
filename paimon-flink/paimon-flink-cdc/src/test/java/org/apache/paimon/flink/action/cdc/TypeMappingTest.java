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

package org.apache.paimon.flink.action.cdc;

import org.junit.jupiter.api.Test;

import static org.apache.paimon.flink.action.cdc.TypeMapping.TypeMappingMode.DATE_TO_STRING;
import static org.apache.paimon.flink.action.cdc.TypeMapping.TypeMappingMode.TIMESTAMP_TO_STRING;
import static org.apache.paimon.flink.action.cdc.TypeMapping.TypeMappingMode.TO_NULLABLE;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link TypeMapping}. */
public class TypeMappingTest {

    @Test
    public void testParseDateToString() {
        TypeMapping typeMapping = TypeMapping.parse(new String[] {"date-to-string"});

        assertThat(typeMapping.containsMode(DATE_TO_STRING)).isTrue();
        assertThat(typeMapping.containsMode(TIMESTAMP_TO_STRING)).isFalse();
        assertThat(DATE_TO_STRING.configString()).isEqualTo("date-to-string");
    }

    @Test
    public void testParseTimestampToString() {
        TypeMapping typeMapping = TypeMapping.parse(new String[] {"timestamp-to-string"});

        assertThat(typeMapping.containsMode(TIMESTAMP_TO_STRING)).isTrue();
        assertThat(typeMapping.containsMode(DATE_TO_STRING)).isFalse();
        assertThat(TIMESTAMP_TO_STRING.configString()).isEqualTo("timestamp-to-string");
    }

    @Test
    public void testParseMultipleModes() {
        TypeMapping typeMapping =
                TypeMapping.parse(
                        new String[] {"date-to-string", "timestamp-to-string", "to-nullable"});

        assertThat(typeMapping.containsMode(DATE_TO_STRING)).isTrue();
        assertThat(typeMapping.containsMode(TIMESTAMP_TO_STRING)).isTrue();
        assertThat(typeMapping.containsMode(TO_NULLABLE)).isTrue();
    }
}
