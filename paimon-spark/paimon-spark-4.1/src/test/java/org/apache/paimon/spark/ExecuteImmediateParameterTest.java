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

package org.apache.paimon.spark;

import org.apache.paimon.spark.catalyst.parser.extensions.PaimonSpark4SqlExtensionsParser;
import org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions;

import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests parameter binding in Spark SQL with the Paimon parser enabled. */
class ExecuteImmediateParameterTest {

    @Test
    void testPositionalParameters() throws IOException {
        assertAnswer("EXECUTE IMMEDIATE 'SELECT ? + ? AS answer' USING 20, 22");
    }

    @Test
    void testNamedParameters() throws IOException {
        assertAnswer("EXECUTE IMMEDIATE 'SELECT :a + :b AS answer' USING 20 AS a, 22 AS b");
    }

    private static void assertAnswer(String sql) throws IOException {
        try (SparkSession spark =
                SparkSession.builder()
                        .master("local[1]")
                        .appName(ExecuteImmediateParameterTest.class.getSimpleName())
                        .config("spark.ui.enabled", "false")
                        .config(
                                "spark.sql.extensions",
                                PaimonSparkSessionExtensions.class.getName())
                        .getOrCreate()) {
            assertThat(spark.sessionState().sqlParser())
                    .isInstanceOf(PaimonSpark4SqlExtensionsParser.class);
            assertThat(spark.sql(sql).head().getInt(0)).isEqualTo(42);
        }
    }
}
