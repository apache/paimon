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

package org.apache.paimon.flink.sink;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.compact.CompactionExecutionException;
import org.apache.paimon.options.Options;

import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.table.data.RowData;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.concurrent.ExecutionException;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/** Tests for {@link MultiTablesStoreCompactOperator}. */
public class MultiTablesStoreCompactOperatorTest {

    @Test
    public void testCloseAfterInitializeStateFailure() throws Exception {
        MultiTablesStoreCompactOperator.Factory operatorFactory =
                new MultiTablesStoreCompactOperator.Factory(
                        () -> {
                            throw new RuntimeException("Failed to load catalog");
                        },
                        "10086",
                        new CheckpointConfig(),
                        true,
                        false,
                        false,
                        new Options());
        try (OneInputStreamOperatorTestHarness<RowData, MultiTableCommittable> harness =
                new OneInputStreamOperatorTestHarness<>(operatorFactory)) {
            harness.setup();
            assertThatThrownBy(harness::initializeEmptyState)
                    .hasMessageContaining("Failed to load catalog");

            assertThatCode(() -> harness.getOperator().close()).doesNotThrowAnyException();
        }
    }

    @Test
    public void testCloseReleasesAllWritersAndCatalogAfterFailure() throws Exception {
        MultiTablesStoreCompactOperator.Factory factory =
                new MultiTablesStoreCompactOperator.Factory(
                        () -> mock(Catalog.class),
                        "commit-user",
                        new CheckpointConfig(),
                        false,
                        false,
                        false,
                        new Options());
        try (OneInputStreamOperatorTestHarness<RowData, MultiTableCommittable> harness =
                new OneInputStreamOperatorTestHarness<>(factory)) {
            harness.setup();
            MultiTablesStoreCompactOperator operator =
                    (MultiTablesStoreCompactOperator) harness.getOperator();
            Catalog catalog = mock(Catalog.class);
            StoreSinkWrite first = mock(StoreSinkWrite.class);
            StoreSinkWrite second = mock(StoreSinkWrite.class);
            operator.catalog = catalog;
            operator.writes = new LinkedHashMap<>();
            operator.writes.put(Identifier.create("db", "first"), first);
            operator.writes.put(Identifier.create("db", "second"), second);
            CompactionExecutionException failure =
                    new CompactionExecutionException(
                            new ExecutionException(new IOException("compaction read failed")));
            doThrow(failure).doNothing().when(first).close();

            assertThatThrownBy(operator::close).isSameAs(failure);
            verify(second).close();
            verify(catalog).close();
        }
    }
}
