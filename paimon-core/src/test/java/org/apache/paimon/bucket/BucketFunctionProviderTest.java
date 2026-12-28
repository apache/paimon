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

package org.apache.paimon.bucket;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.factories.FactoryException;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for bucket function provider discovery. */
class BucketFunctionProviderTest {

    @Test
    void staticProviderReceivesOnlyTheNormalizedKeyType() {
        BucketFunctionFactory factory =
                new StaticBucketFunctionFactory() {
                    @Override
                    public String identifier() {
                        return "static-test";
                    }

                    @Override
                    public BucketFunction create(DataType keyType) {
                        assertThat(keyType).isEqualTo(DataTypes.INT());
                        return (row, count) -> 0;
                    }
                };
        Options options = new Options();
        options.setString("test.bucket-shift", "2");
        RowType key = DataTypes.ROW(DataTypes.FIELD(7, "renamed", DataTypes.INT().notNull()));
        assertThat(factory.create(key, options)).isNotNull();
        assertThatThrownBy(
                        () -> factory.create(RowType.of(DataTypes.INT(), DataTypes.INT()), options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("single bucket key");
    }

    @Test
    void missingProviderDoesNotFallBackToDefault() {
        CoreOptions options =
                new CoreOptions(
                        Collections.singletonMap(
                                "bucket-function.provider", "missing-test-provider"));
        RowType keyType = DataTypes.ROW(DataTypes.FIELD(0, "id", DataTypes.INT()));

        assertThatThrownBy(() -> BucketFunction.create(options, keyType))
                .isInstanceOf(FactoryException.class);
    }
}
