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

package org.apache.paimon.catalog;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.PagedList;
import org.apache.paimon.consumer.ConsumerInfo;
import org.apache.paimon.function.Function;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaEvolutionConflictException;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

/** Tests for {@link DelegateCatalog}. */
class DelegateCatalogTest {

    private static final Identifier IDENTIFIER = Identifier.create("db", "t");

    @Test
    void testCreatePartitionsCarriesStatisticsAndModeToTheWrappedCatalog() throws Exception {
        Catalog wrapped = mock(Catalog.class);
        Catalog delegating = new TestDelegateCatalog(wrapped);
        List<Map<String, String>> specs =
                Arrays.asList(
                        Collections.singletonMap("dt", "20260728"),
                        Collections.singletonMap("dt", "20260729"));
        List<PartitionStatistics> statistics =
                Collections.singletonList(
                        new PartitionStatistics(specs.get(0), 3L, 300L, 1L, 1000L, -1));

        delegating.createPartitions(IDENTIFIER, specs, true, statistics, false, null);

        verify(wrapped).createPartitions(IDENTIFIER, specs, true, statistics, false, null);
        // Falling through to the two-argument call is how the statistics would go missing.
        verify(wrapped, never()).createPartitions(any(), anyList());
    }

    @Test
    void testCreatePartitionsCarriesTheAbsenceOfStatisticsThrough() throws Exception {
        Catalog wrapped = mock(Catalog.class);
        Catalog delegating = new TestDelegateCatalog(wrapped);
        List<Map<String, String>> specs =
                Collections.singletonList(Collections.singletonMap("dt", "20260728"));

        delegating.createPartitions(IDENTIFIER, specs, false, null, false, null);

        verify(wrapped).createPartitions(IDENTIFIER, specs, false, null, false, null);
    }

    @Test
    void testCreatePartitionsCarriesOptionsToTheWrappedCatalog() throws Exception {
        Catalog wrapped = mock(Catalog.class);
        Catalog delegating = new TestDelegateCatalog(wrapped);
        Map<String, String> spec = Collections.singletonMap("dt", "20260728");
        List<Map<String, String>> specs = Collections.singletonList(spec);
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.PATH.key(), "file:/archive/dt=20260728");
        options.put("owner", "data-platform");
        List<Map<String, String>> partitionOptions = Collections.singletonList(options);

        delegating.createPartitions(IDENTIFIER, specs, true, null, false, partitionOptions);

        verify(wrapped).createPartitions(IDENTIFIER, specs, true, null, false, partitionOptions);
        verify(wrapped, never()).createPartitions(IDENTIFIER, specs, true, null, false, null);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testListConsumersPaged(boolean caching) throws Exception {
        Catalog wrapped = mock(Catalog.class);
        Catalog delegating = delegatingCatalog(wrapped, caching);
        PagedList<ConsumerInfo> consumers =
                new PagedList<>(
                        Collections.singletonList(new ConsumerInfo("consumer", 42L)), "next-page");
        when(wrapped.listConsumersPaged(IDENTIFIER, 10, "page-token")).thenReturn(consumers);

        assertThat(delegating.listConsumersPaged(IDENTIFIER, 10, "page-token")).isSameAs(consumers);
        verify(wrapped).listConsumersPaged(IDENTIFIER, 10, "page-token");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testListConsumersPagedWithDefaultPagination(boolean caching) throws Exception {
        Catalog wrapped = mock(Catalog.class);
        Catalog delegating = delegatingCatalog(wrapped, caching);
        PagedList<ConsumerInfo> consumers = new PagedList<>(Collections.emptyList(), null);
        when(wrapped.listConsumersPaged(IDENTIFIER, null, null)).thenReturn(consumers);

        assertThat(delegating.listConsumersPaged(IDENTIFIER, null, null)).isSameAs(consumers);
        verify(wrapped).listConsumersPaged(IDENTIFIER, null, null);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testResetConsumer(boolean caching) throws Exception {
        Catalog wrapped = mock(Catalog.class);
        Catalog delegating = delegatingCatalog(wrapped, caching);

        delegating.resetConsumer(IDENTIFIER, "consumer", 42L);
        delegating.resetConsumer(IDENTIFIER, "consumer", null);

        verify(wrapped).resetConsumer(IDENTIFIER, "consumer", 42L);
        verify(wrapped).resetConsumer(IDENTIFIER, "consumer", null);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testConsumerOperationsPreserveExceptions(boolean caching) throws Exception {
        for (Exception exception :
                new Exception[] {
                    new Catalog.TableNotExistException(IDENTIFIER),
                    new Catalog.TableNoPermissionException(IDENTIFIER)
                }) {
            Catalog wrapped = mock(Catalog.class);
            Catalog delegating = delegatingCatalog(wrapped, caching);
            when(wrapped.listConsumersPaged(IDENTIFIER, null, null)).thenThrow(exception);
            doThrow(exception).when(wrapped).resetConsumer(IDENTIFIER, "consumer", null);

            assertThatThrownBy(() -> delegating.listConsumersPaged(IDENTIFIER, null, null))
                    .isSameAs(exception);
            assertThatThrownBy(() -> delegating.resetConsumer(IDENTIFIER, "consumer", null))
                    .isSameAs(exception);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testUnsupportedConsumerOperations(boolean caching) throws Exception {
        Catalog wrapped = mock(Catalog.class, CALLS_REAL_METHODS);
        Catalog delegating = delegatingCatalog(wrapped, caching);

        assertThatThrownBy(() -> delegating.listConsumersPaged(IDENTIFIER, null, null))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("This catalog does not support list consumers");
        assertThatThrownBy(() -> delegating.resetConsumer(IDENTIFIER, "consumer", null))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("This catalog does not support reset consumer");
        verify(wrapped).listConsumersPaged(IDENTIFIER, null, null);
        verify(wrapped).resetConsumer(IDENTIFIER, "consumer", null);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testListFunctionsPaged(boolean caching) throws Exception {
        Catalog wrapped = mock(Catalog.class);
        Catalog delegating = delegatingCatalog(wrapped, caching);
        PagedList<String> functions =
                new PagedList<>(Collections.singletonList("function"), "next-page");
        when(wrapped.listFunctionsPaged("db", 10, "page-token", "func%")).thenReturn(functions);

        assertThat(delegating.listFunctionsPaged("db", 10, "page-token", "func%"))
                .isSameAs(functions);
        verify(wrapped).listFunctionsPaged("db", 10, "page-token", "func%");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testListFunctionsPagedGlobally(boolean caching) {
        Catalog wrapped = mock(Catalog.class);
        Catalog delegating = delegatingCatalog(wrapped, caching);
        PagedList<Identifier> functions =
                new PagedList<>(Collections.singletonList(IDENTIFIER), "next-page");
        when(wrapped.listFunctionsPagedGlobally("db%", "func%", 10, "page-token"))
                .thenReturn(functions);

        assertThat(delegating.listFunctionsPagedGlobally("db%", "func%", 10, "page-token"))
                .isSameAs(functions);
        verify(wrapped).listFunctionsPagedGlobally("db%", "func%", 10, "page-token");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testListFunctionDetailsPaged(boolean caching) throws Exception {
        Catalog wrapped = mock(Catalog.class);
        Catalog delegating = delegatingCatalog(wrapped, caching);
        PagedList<Function> functions =
                new PagedList<>(Collections.singletonList(mock(Function.class)), "next-page");
        when(wrapped.listFunctionDetailsPaged("db", 10, "page-token", "func%"))
                .thenReturn(functions);

        assertThat(delegating.listFunctionDetailsPaged("db", 10, "page-token", "func%"))
                .isSameAs(functions);
        verify(wrapped).listFunctionDetailsPaged("db", 10, "page-token", "func%");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testFunctionPaginationWithDefaults(boolean caching) throws Exception {
        Catalog wrapped = mock(Catalog.class);
        Catalog delegating = delegatingCatalog(wrapped, caching);
        PagedList<String> names = new PagedList<>(Collections.emptyList(), null);
        PagedList<Identifier> identifiers = new PagedList<>(Collections.emptyList(), null);
        PagedList<Function> details = new PagedList<>(Collections.emptyList(), null);
        when(wrapped.listFunctionsPaged("db", null, null, null)).thenReturn(names);
        when(wrapped.listFunctionsPagedGlobally(null, null, null, null)).thenReturn(identifiers);
        when(wrapped.listFunctionDetailsPaged("db", null, null, null)).thenReturn(details);

        assertThat(delegating.listFunctionsPaged("db", null, null, null)).isSameAs(names);
        assertThat(delegating.listFunctionsPagedGlobally(null, null, null, null))
                .isSameAs(identifiers);
        assertThat(delegating.listFunctionDetailsPaged("db", null, null, null)).isSameAs(details);
        verify(wrapped).listFunctionsPaged("db", null, null, null);
        verify(wrapped).listFunctionsPagedGlobally(null, null, null, null);
        verify(wrapped).listFunctionDetailsPaged("db", null, null, null);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testFunctionOperationsPreserveExceptions(boolean caching) throws Exception {
        for (Exception exception :
                new Exception[] {
                    new Catalog.DatabaseNotExistException("db"),
                    new UnsupportedOperationException("unsupported")
                }) {
            Catalog wrapped = mock(Catalog.class);
            Catalog delegating = delegatingCatalog(wrapped, caching);
            when(wrapped.listFunctionsPaged("db", null, null, null)).thenThrow(exception);
            when(wrapped.listFunctionDetailsPaged("db", null, null, null)).thenThrow(exception);

            assertThatThrownBy(() -> delegating.listFunctionsPaged("db", null, null, null))
                    .isSameAs(exception);
            assertThatThrownBy(() -> delegating.listFunctionDetailsPaged("db", null, null, null))
                    .isSameAs(exception);
            if (exception instanceof RuntimeException) {
                when(wrapped.listFunctionsPagedGlobally(null, null, null, null))
                        .thenThrow(exception);
                assertThatThrownBy(
                                () -> delegating.listFunctionsPagedGlobally(null, null, null, null))
                        .isSameAs(exception);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDefaultFunctionOperations(boolean caching) throws Exception {
        Catalog wrapped = mock(Catalog.class, CALLS_REAL_METHODS);
        Catalog delegating = delegatingCatalog(wrapped, caching);
        when(wrapped.listFunctions("db")).thenReturn(Collections.singletonList("function"));

        PagedList<String> names = delegating.listFunctionsPaged("db", null, null, null);
        assertThat(names.getElements()).containsExactly("function");
        assertThat(names.getNextPageToken()).isNull();
        PagedList<Function> details = delegating.listFunctionDetailsPaged("db", null, null, null);
        assertThat(details.getElements()).isEmpty();
        assertThat(details.getNextPageToken()).isNull();
        assertThatThrownBy(() -> delegating.listFunctionsPagedGlobally(null, null, null, null))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Current Catalog does not support listFunctionsPagedGlobally");
        verify(wrapped).listFunctionsPaged("db", null, null, null);
        verify(wrapped).listFunctionDetailsPaged("db", null, null, null);
        verify(wrapped).listFunctionsPagedGlobally(null, null, null, null);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testInvalidateTable(boolean caching) {
        Catalog wrapped = mock(Catalog.class);
        Catalog delegating = delegatingCatalog(wrapped, caching);

        delegating.invalidateTable(IDENTIFIER);

        verify(wrapped).invalidateTable(IDENTIFIER);
        verifyNoMoreInteractions(wrapped);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDefaultAlterTableWithExpectedBaseSchemaId(boolean caching) throws Exception {
        Catalog wrapped = mock(Catalog.class, CALLS_REAL_METHODS);
        FileStoreTable table = mock(FileStoreTable.class);
        TableSchema schema = mock(TableSchema.class);
        when(schema.id()).thenReturn(2L);
        when(table.schema()).thenReturn(schema);
        when(wrapped.getTable(IDENTIFIER)).thenReturn(table);

        List<SchemaChange> changes =
                Collections.singletonList(SchemaChange.addColumn("c", DataTypes.INT()));
        doNothing().when(wrapped).alterTable(IDENTIFIER, changes, false);

        Catalog delegating = delegatingCatalog(wrapped, caching);
        delegating.alterTable(IDENTIFIER, changes, false, 2L);
        verify(wrapped).alterTable(IDENTIFIER, changes, false);

        assertThatThrownBy(() -> delegating.alterTable(IDENTIFIER, changes, false, 1L))
                .isInstanceOf(SchemaEvolutionConflictException.class)
                .satisfies(
                        t -> {
                            SchemaEvolutionConflictException conflict =
                                    (SchemaEvolutionConflictException) t;
                            assertThat(conflict.expectedBaseSchemaId()).isEqualTo(1L);
                            assertThat(conflict.actualSchemaId()).isEqualTo(2L);
                        });
    }

    private static Catalog delegatingCatalog(Catalog wrapped, boolean caching) {
        return caching
                ? new CachingCatalog(wrapped, new Options())
                : new TestDelegateCatalog(wrapped);
    }

    /** {@link DelegateCatalog} forwards every operation; these tests never rebuild one. */
    private static class TestDelegateCatalog extends DelegateCatalog {

        TestDelegateCatalog(Catalog wrapped) {
            super(wrapped);
        }

        @Override
        public CatalogLoader catalogLoader() {
            return wrapped.catalogLoader();
        }
    }
}
