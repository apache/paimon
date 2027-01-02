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

package org.apache.paimon.table;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogLockContext;
import org.apache.paimon.catalog.CatalogLockFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.catalog.SnapshotCommit;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.operation.Lock;
import org.apache.paimon.options.Options;
import org.apache.paimon.rest.RESTApi;
import org.apache.paimon.rest.RESTCatalog;
import org.apache.paimon.rest.RESTCatalogFactory;
import org.apache.paimon.rest.RESTCatalogInternalOptions;
import org.apache.paimon.rest.RESTCatalogLoader;
import org.apache.paimon.rest.RESTCatalogOptions;
import org.apache.paimon.rest.RESTUtil;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.SnapshotManager;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.Collections;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.paimon.options.CatalogOptions.METASTORE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Tests for {@link CatalogEnvironment}. */
class CatalogEnvironmentTest {

    private static final String READ_VIA_OPTION = RESTApi.HEADER_PREFIX + RESTApi.READ_VIA_HEADER;

    @ParameterizedTest
    @ValueSource(strings = {"main", "dev"})
    void testCatalogTableRollbackUsesRuntimeBranch(String branch) throws Exception {
        Catalog catalog = mock(Catalog.class);
        CatalogEnvironment environment =
                new CatalogEnvironment(
                        new Identifier("db", "table", "original"),
                        "table-id",
                        () -> catalog,
                        null,
                        null,
                        null,
                        true,
                        false);
        Instant instant = Instant.snapshot(1L);
        environment.catalogTableRollback(branch).rollbackTo(instant, 2L);
        verify(catalog).rollbackTo(new Identifier("db", "table", branch), "table-id", instant, 2L);
    }

    @ParameterizedTest
    @CsvSource({"main,table-id", "dev,table-id", "main,", "dev,"})
    void testCatalogTableRollbackPreservesTableUuid(String branch, String tableUuid)
            throws Exception {
        Catalog catalog = mock(Catalog.class);
        CatalogEnvironment environment =
                new CatalogEnvironment(
                        new Identifier("db", "table", branch),
                        tableUuid,
                        () -> catalog,
                        null,
                        null,
                        null,
                        true,
                        false);
        Instant instant = Instant.tag("tag-1");
        environment.catalogTableRollback(null).rollbackTo(instant, null);
        verify(catalog).rollbackTo(new Identifier("db", "table", branch), tableUuid, instant, null);
    }

    @ParameterizedTest
    @CsvSource({
        "main,main,table-id,table-id",
        "dev,dev,branch-id,branch-id",
        "main,dev,table-id,",
        "dev,main,branch-id,",
        "main,main,,",
        "main,dev,,"
    })
    void testCopiedEnvironmentRollbackUsesTargetIdentity(
            String sourceBranch, String targetBranch, String sourceUuid, String expectedUuid)
            throws Exception {
        Catalog catalog = mock(Catalog.class);
        Identifier sourceIdentifier =
                "main".equals(sourceBranch)
                        ? Identifier.create("db", "table")
                        : new Identifier("db", "table", sourceBranch);
        CatalogEnvironment environment =
                new CatalogEnvironment(
                        sourceIdentifier, sourceUuid, () -> catalog, null, null, null, true, false);
        Identifier targetIdentifier = new Identifier("db", "table", targetBranch);
        CatalogEnvironment copied = environment.copy(targetIdentifier);

        Instant snapshot = Instant.snapshot(1L);
        copied.catalogTableRollback(null).rollbackTo(snapshot, 2L);
        verify(catalog).rollbackTo(targetIdentifier, expectedUuid, snapshot, 2L);

        Instant tag = Instant.tag("checkpoint");
        copied.snapshotLoader().rollback(tag);
        verify(catalog).rollbackTo(targetIdentifier, expectedUuid, tag, null);
        assertThat(environment.uuid()).isEqualTo(sourceUuid);
    }

    @Test
    void testCatalogTableRollbackWithoutCatalogReturnsNull() {
        assertThat(CatalogEnvironment.empty().catalogTableRollback(null)).isNull();
    }

    @Test
    void testCatalogTableRollbackWithoutVersionManagementReturnsNull() {
        Catalog catalog = mock(Catalog.class);
        CatalogEnvironment environment =
                new CatalogEnvironment(null, null, () -> catalog, null, null, null, false, false);
        assertThat(environment.catalogTableRollback(null)).isNull();
        assertThat(environment.catalogTableRollback("dev")).isNull();
        verifyNoInteractions(catalog);
    }

    @Test
    void testSnapshotLoaderWithoutVersionManagementReturnsNull() {
        CatalogEnvironment environment =
                new CatalogEnvironment(
                        Identifier.create("db", "table"),
                        "table-uuid",
                        () -> {
                            throw new AssertionError("Catalog should not be loaded");
                        },
                        null,
                        null,
                        null,
                        false,
                        false);
        assertThat(environment.snapshotLoader()).isNull();
    }

    @Test
    void testRestCatalogLoaderPreservesName() throws Exception {
        Options options = new Options();
        options.set(RESTCatalogOptions.URI, "https://example.invalid");
        options.set(RESTCatalogOptions.TOKEN_PROVIDER, "bear");
        options.set(RESTCatalogOptions.TOKEN, "token");
        options.set(RESTCatalogInternalOptions.PREFIX, "warehouse");
        CatalogContext context = CatalogContext.create(options).withName("prod");
        try (RESTCatalog catalog = new RESTCatalogLoader(context).load()) {
            assertThat(catalog.catalogLoader().context().name()).isEqualTo("prod");
        }
    }

    @Test
    void testDependencyReadContextForRestCatalog() {
        Identifier root = Identifier.create("db", "root$branch_dev");
        Options options = new Options();
        options.set("other-option", "value");
        CatalogContext context = CatalogContext.create(options).withName("prod");
        CatalogEnvironment environment = restEnvironment(root, context);

        CatalogContext dependencyContext = environment.dependencyReadContext();

        assertThat(dependencyContext).isNotSameAs(context);
        assertThat(dependencyContext.name()).isEqualTo("prod");
        assertThat(context.options().containsKey(READ_VIA_OPTION)).isFalse();
        assertThat(dependencyContext.options().get(METASTORE))
                .isEqualTo(RESTCatalogFactory.IDENTIFIER);
        assertThat(dependencyContext.options().get("other-option")).isEqualTo("value");
        Identifier readVia =
                JsonSerdeUtil.fromJson(
                        RESTUtil.decodeString(dependencyContext.options().get(READ_VIA_OPTION)),
                        Identifier.class);
        assertThat(readVia).isEqualTo(root);
    }

    @Test
    void testDependencyReadContextPreservesOutermostTable() {
        Identifier outermost = Identifier.create("db", "outermost");
        Options options = new Options();
        options.set(READ_VIA_OPTION, RESTUtil.encodeString(JsonSerdeUtil.toFlatJson(outermost)));
        CatalogContext context = CatalogContext.create(options);
        CatalogEnvironment environment =
                restEnvironment(Identifier.create("db", "intermediate"), context);

        assertThat(environment.dependencyReadContext()).isSameAs(context);
        assertThat(context.options().get(READ_VIA_OPTION))
                .isEqualTo(RESTUtil.encodeString(JsonSerdeUtil.toFlatJson(outermost)));
    }

    @Test
    void testDependencyReadContextDoesNotAffectOtherCatalogs() {
        CatalogContext context = CatalogContext.create(new Options());
        CatalogEnvironment environment = environment(Identifier.create("db", "table"), context);

        assertThat(environment.dependencyReadContext()).isSameAs(context);
        assertThat(context.options().containsKey(READ_VIA_OPTION)).isFalse();
    }

    @Test
    void testDependencyReadContextForExternalRestTable() {
        Options options = new Options();
        options.set(METASTORE, RESTCatalogFactory.IDENTIFIER);
        CatalogContext context = CatalogContext.create(options);
        CatalogEnvironment environment = environment(Identifier.create("db", "external"), context);

        assertThat(environment.dependencyReadContext()).isNotSameAs(context);
    }

    @Test
    void testDependencyReadContextPreservesCustomRestMetastore() {
        Options options = new Options();
        options.set(METASTORE, "custom-rest");
        CatalogContext context = CatalogContext.create(options);
        CatalogEnvironment environment = restEnvironment(Identifier.create("db", "table"), context);

        CatalogContext dependencyContext = environment.dependencyReadContext();

        assertThat(dependencyContext).isNotSameAs(context);
        assertThat(dependencyContext.options().get(METASTORE)).isEqualTo("custom-rest");
    }

    @Test
    void testAppendTableUsesDependencyReadContext() {
        CatalogEnvironment environment = mock(CatalogEnvironment.class);
        when(environment.dependencyReadContext()).thenReturn(CatalogContext.create(new Options()));
        Options options = new Options();
        options.set(CoreOptions.DATA_EVOLUTION_ENABLED, true);
        options.set(CoreOptions.ROW_TRACKING_ENABLED, true);
        TableSchema schema =
                new TableSchema(
                        0,
                        Collections.singletonList(new DataField(0, "id", DataTypes.INT())),
                        0,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options.toMap(),
                        null);
        AppendOnlyFileStoreTable table =
                new AppendOnlyFileStoreTable(
                        mock(FileIO.class), new Path("file:/tmp/table"), schema, environment);

        table.newRead();

        verify(environment).dependencyReadContext();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testWriterLockUsesCatalogAndRuntimeOptions(boolean supportsVersionManagement)
            throws Exception {
        Catalog catalog = mock(Catalog.class);
        Lock delegate = mock(Lock.class);
        when(delegate.runWithLock(any()))
                .thenAnswer(invocation -> ((Callable<?>) invocation.getArgument(0)).call());
        Options options = new Options();
        options.set(CoreOptions.BRANCH, "dev");
        Identifier branch = new Identifier("db", "table", "dev");
        when(catalog.createLock(branch, "table-id", "writer", options)).thenReturn(delegate);
        CatalogEnvironment environment =
                new CatalogEnvironment(
                        Identifier.create("db", "table"),
                        "table-id",
                        () -> catalog,
                        null,
                        null,
                        null,
                        supportsVersionManagement,
                        false);
        try (SnapshotCommit publisher =
                environment.snapshotCommit(
                        mock(SnapshotManager.class), new CoreOptions(options), "writer")) {
            assertThat(publisher.runWithLock(() -> "published")).isEqualTo("published");
        }
        verify(catalog).createLock(branch, "table-id", "writer", options);
        verify(delegate).ensureValid();
        verify(delegate).close();
        verify(catalog).close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testLockCloseFailureStillClosesCatalog(boolean supportsVersionManagement)
            throws Exception {
        Catalog catalog = mock(Catalog.class);
        Lock lock = mock(Lock.class);
        when(catalog.createLock(any(), any(), any(), any())).thenReturn(lock);
        doThrow(new IOException("Lock close failed")).when(lock).close();
        CatalogEnvironment environment =
                new CatalogEnvironment(
                        Identifier.create("db", "table"),
                        "table-id",
                        () -> catalog,
                        null,
                        null,
                        null,
                        supportsVersionManagement,
                        false);
        SnapshotCommit publisher =
                environment.snapshotCommit(
                        mock(SnapshotManager.class), new CoreOptions(new Options()), "writer");
        assertThatThrownBy(publisher::close)
                .isInstanceOf(IOException.class)
                .hasMessage("Lock close failed");
        verify(lock).close();
        verify(catalog).close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPublisherCreationFailureClosesResources(boolean useCatalogLoader) throws Exception {
        Catalog catalog = mock(Catalog.class);
        Lock lock = mock(Lock.class);
        when(catalog.createLock(any(), any(), any(), any())).thenReturn(lock);
        CatalogLockFactory factory = mock(CatalogLockFactory.class);
        when(factory.createLock(any(), any(), any(), any(), any())).thenReturn(lock);
        SnapshotManager manager = mock(SnapshotManager.class);
        when(manager.fileIO()).thenThrow(new IllegalStateException("IO unavailable"));
        CatalogEnvironment environment =
                new CatalogEnvironment(
                        Identifier.create("db", "table"),
                        "table-id",
                        useCatalogLoader ? () -> catalog : null,
                        factory,
                        CatalogLockContext.fromOptions(new Options()),
                        null,
                        false,
                        false);
        assertThatThrownBy(
                        () ->
                                environment.snapshotCommit(
                                        manager, new CoreOptions(new Options()), "writer"))
                .hasMessage("IO unavailable");
        verify(lock).close();
        if (useCatalogLoader) {
            verify(catalog).close();
        } else {
            verifyNoInteractions(catalog);
        }
    }

    @Test
    void testFactoryBindsRuntimeIdentityWithoutCatalogLoader() throws Exception {
        CatalogLockFactory factory = mock(CatalogLockFactory.class);
        CatalogLockContext context = CatalogLockContext.fromOptions(new Options());
        Lock backend =
                new Lock() {
                    @Override
                    public AutoCloseable acquire() throws Exception {
                        return () -> {};
                    }

                    @Override
                    public void close() {}
                };
        Options options = new Options();
        options.set(CoreOptions.BRANCH, "dev");
        Identifier branch = new Identifier("db", "table", "dev");
        when(factory.createLock(context, branch, "table-id", "writer", options))
                .thenReturn(backend);
        CatalogEnvironment environment =
                new CatalogEnvironment(
                        Identifier.create("db", "table"),
                        "table-id",
                        null,
                        factory,
                        context,
                        null,
                        false,
                        false);
        try (SnapshotCommit publisher =
                environment.snapshotCommit(
                        mock(SnapshotManager.class), new CoreOptions(options), "writer")) {
            assertThat(publisher.runWithLock(() -> "published")).isEqualTo("published");
        }
        verify(factory).createLock(context, branch, "table-id", "writer", options);
    }

    @Test
    void testCatalogPolicyIsAuthoritativeOverSerializedFactory() throws Exception {
        Catalog catalog = mock(Catalog.class);
        CatalogLockFactory factory = mock(CatalogLockFactory.class);
        when(catalog.createLock(any(), any(), any(), any())).thenReturn(Lock.empty());
        CatalogEnvironment environment =
                new CatalogEnvironment(
                        Identifier.create("db", "table"),
                        "table-id",
                        () -> catalog,
                        factory,
                        CatalogLockContext.fromOptions(new Options()),
                        null,
                        false,
                        false);
        try (SnapshotCommit publisher =
                environment.snapshotCommit(
                        mock(SnapshotManager.class), new CoreOptions(new Options()), "writer")) {
            assertThat(publisher.runWithLock(() -> "published")).isEqualTo("published");
        }
        verifyNoInteractions(factory);
        verify(catalog).close();
    }

    @Test
    void testFailedLockCreationClosesCatalog() throws Exception {
        Catalog catalog = mock(Catalog.class);
        when(catalog.createLock(any(), any(), any(), any()))
                .thenThrow(new IllegalArgumentException("Unsupported"));
        CatalogEnvironment environment =
                new CatalogEnvironment(
                        Identifier.create("db", "table"),
                        "table-id",
                        () -> catalog,
                        null,
                        null,
                        null,
                        true,
                        false);
        assertThatThrownBy(
                        () ->
                                environment.snapshotCommit(
                                        mock(SnapshotManager.class),
                                        new CoreOptions(new Options()),
                                        "writer"))
                .hasMessage("Unsupported");
        verify(catalog).close();
    }

    @Test
    void testDirectSnapshotCommitUsesBoundPublicationLock() throws Exception {
        CatalogLockFactory factory = mock(CatalogLockFactory.class);
        AtomicBoolean held = new AtomicBoolean();
        Lock backend =
                new Lock() {
                    @Override
                    public AutoCloseable acquire() throws Exception {
                        held.set(true);
                        return () -> {
                            held.set(false);
                        };
                    }

                    @Override
                    public void close() {}
                };
        CatalogLockContext context = CatalogLockContext.fromOptions(new Options());
        when(factory.createLock(
                        context, Identifier.create("db", "table"), null, "writer", new Options()))
                .thenReturn(backend);
        SnapshotManager manager = mock(SnapshotManager.class);
        FileIO fileIO = mock(FileIO.class);
        Path snapshotPath = new Path("file:/table/snapshot/snapshot-1");
        when(manager.fileIO()).thenReturn(fileIO);
        when(manager.branch()).thenReturn("main");
        when(manager.snapshotPath(1L)).thenReturn(snapshotPath);
        when(fileIO.tryToWriteAtomic(snapshotPath, "{}")).thenReturn(true);
        Snapshot snapshot = mock(Snapshot.class);
        when(snapshot.id()).thenReturn(1L);
        when(snapshot.toJson())
                .thenAnswer(
                        invocation -> {
                            assertThat(held.get()).isTrue();
                            return "{}";
                        });
        CatalogEnvironment environment =
                new CatalogEnvironment(
                        Identifier.create("db", "table"),
                        null,
                        null,
                        factory,
                        context,
                        null,
                        false,
                        false);
        try (SnapshotCommit publisher =
                environment.snapshotCommit(manager, new CoreOptions(new Options()), "writer")) {
            assertThat(publisher.commit(null, snapshot, "main", Collections.emptyList())).isTrue();
        }
        assertThat(held.get()).isFalse();
        verify(factory)
                .createLock(
                        context, Identifier.create("db", "table"), null, "writer", new Options());
    }

    private static CatalogEnvironment environment(
            Identifier identifier, CatalogContext catalogContext) {
        return new CatalogEnvironment(
                identifier, null, null, null, null, catalogContext, false, false);
    }

    private static CatalogEnvironment restEnvironment(
            Identifier identifier, CatalogContext catalogContext) {
        return new CatalogEnvironment(
                identifier,
                null,
                new RESTCatalogLoader(catalogContext),
                null,
                null,
                catalogContext,
                false,
                false);
    }
}
