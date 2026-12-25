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
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BlobData;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.ReadBufferIOException;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.SeekableInputStreamWrapper;
import org.apache.paimon.fs.cache.CachingFileIO;
import org.apache.paimon.fs.cache.LocalMemoryCacheManager;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestSidecar;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.Partition;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.rest.exceptions.BadRequestException;
import org.apache.paimon.rest.exceptions.RESTException;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.table.system.SystemTableLoader;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VarCharType;
import org.apache.paimon.utils.FakeTicker;
import org.apache.paimon.utils.FileType;

import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Cache;
import org.apache.paimon.shade.guava30.com.google.common.collect.Lists;

import org.assertj.core.api.Assertions;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.net.SocketTimeoutException;
import java.nio.channels.AsynchronousCloseException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.InterruptedByTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static java.util.Collections.emptyList;
import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static org.apache.paimon.data.BinaryString.fromString;
import static org.apache.paimon.options.CatalogOptions.CACHE_EXPIRE_AFTER_ACCESS;
import static org.apache.paimon.options.CatalogOptions.CACHE_FILE_FORMAT_METADATA_MAX_SIZE;
import static org.apache.paimon.options.CatalogOptions.CACHE_GLOBAL_INDEX_CONTENT_MAX_SIZE;
import static org.apache.paimon.options.CatalogOptions.CACHE_GLOBAL_INDEX_METADATA_MAX_SIZE;
import static org.apache.paimon.options.CatalogOptions.CACHE_MANIFEST_MAX_MEMORY;
import static org.apache.paimon.options.CatalogOptions.CACHE_MANIFEST_SIDECAR_MAX_MEMORY;
import static org.apache.paimon.options.CatalogOptions.CACHE_MANIFEST_SMALL_FILE_MEMORY;
import static org.apache.paimon.options.CatalogOptions.CACHE_MANIFEST_SMALL_FILE_THRESHOLD;
import static org.apache.paimon.options.CatalogOptions.CACHE_MANIFEST_SOFT_VALUES;
import static org.apache.paimon.options.CatalogOptions.CACHE_PARTITION_MAX_NUM;
import static org.apache.paimon.options.CatalogOptions.CACHE_SNAPSHOT_MAX_NUM_PER_TABLE;
import static org.apache.paimon.utils.CommonTestUtils.waitUtil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.when;

class CachingCatalogTest extends CatalogTestBase {

    private static final Duration EXPIRATION_TTL = Duration.ofMinutes(5);
    private static final Duration HALF_OF_EXPIRATION = EXPIRATION_TTL.dividedBy(2);

    private FakeTicker ticker;

    @BeforeEach
    public void setUp() throws Exception {
        super.setUp();
        catalog = new FileSystemCatalog(fileIO, new Path(warehouse));
        ticker = new FakeTicker();
        catalog.createDatabase("db", false);
    }

    @Override
    @Test
    public void testListDatabasesWhenNoDatabases() {
        List<String> databases = catalog.listDatabases();
        assertThat(databases).contains("db");
    }

    @Test
    public void testInvalidateWhenDatabaseIsAltered() throws Exception {
        Catalog mockcatalog = Mockito.mock(Catalog.class);
        Catalog catalog = new CachingCatalog(mockcatalog, new Options());
        String databaseName = "db";
        boolean ignoreIfExists = false;
        Database database = Database.of(databaseName);
        Database secondDatabase = Database.of(databaseName);
        when(mockcatalog.getDatabase(databaseName)).thenReturn(database, secondDatabase);
        doNothing().when(mockcatalog).alterDatabase(databaseName, emptyList(), ignoreIfExists);
        Database cachingDatabase = catalog.getDatabase(databaseName);
        assertThat(cachingDatabase.name()).isEqualTo(databaseName);
        catalog.alterDatabase(databaseName, emptyList(), ignoreIfExists);
        Database newCachingDatabase = catalog.getDatabase(databaseName);
        // same as secondDatabase means cache is invalidated, so call getDatabase again then return
        // secondDatabase
        assertThat(newCachingDatabase).isNotSameAs(database);
        assertThat(newCachingDatabase).isSameAs(secondDatabase);
    }

    @Test
    public void testInvalidateSystemTablesIfBaseTableIsModified() throws Exception {
        Catalog catalog = new CachingCatalog(this.catalog, new Options());
        Identifier tableIdent = new Identifier("db", "tbl");
        catalog.createTable(new Identifier("db", "tbl"), DEFAULT_TABLE_SCHEMA, false);
        Identifier sysIdent = new Identifier("db", "tbl$files");
        Table sysTable = catalog.getTable(sysIdent);
        catalog.alterTable(tableIdent, SchemaChange.addColumn("col3", DataTypes.INT()), false);
        assertThat(catalog.getTable(sysIdent)).isNotSameAs(sysTable);
    }

    @Test
    public void testInvalidateSysTablesIfBaseTableIsDropped() throws Exception {
        TestableCachingCatalog catalog =
                new TestableCachingCatalog(this.catalog, EXPIRATION_TTL, ticker);
        Identifier tableIdent = new Identifier("db", "tbl");
        catalog.createTable(new Identifier("db", "tbl"), DEFAULT_TABLE_SCHEMA, false);
        Identifier sysIdent = new Identifier("db", "tbl$files");
        // get system table will only cache the origin table
        catalog.getTable(sysIdent);
        assertThat(catalog.tableCache.asMap()).containsKey(tableIdent);
        assertThat(catalog.tableCache.asMap()).doesNotContainKey(sysIdent);
        // test case sensitivity
        Identifier sysIdent1 = new Identifier("db", "tbl$SNAPSHOTS");
        catalog.getTable(sysIdent1);
        assertThat(catalog.tableCache.asMap()).doesNotContainKey(sysIdent1);

        catalog.dropTable(tableIdent, false);
        assertThat(catalog.tableCache.asMap()).doesNotContainKey(tableIdent);
        assertThatThrownBy(() -> catalog.getTable(sysIdent))
                .hasMessage("Table db.tbl does not exist.");
        assertThatThrownBy(() -> catalog.getTable(sysIdent1))
                .hasMessage("Table db.tbl does not exist.");
    }

    @Test
    public void testInvalidateBranchIfBaseTableIsDropped() throws Exception {
        TestableCachingCatalog catalog =
                new TestableCachingCatalog(this.catalog, EXPIRATION_TTL, ticker);
        Identifier tableIdent = new Identifier("db", "tbl");
        catalog.createTable(new Identifier("db", "tbl"), DEFAULT_TABLE_SCHEMA, false);
        catalog.getTable(tableIdent).createBranch("b1");

        Identifier branchIdent = new Identifier("db", "tbl$branch_b1");
        Identifier branchSysIdent = new Identifier("db", "tbl$branch_b1$FILES");
        // get system table will only cache the origin table
        catalog.getTable(branchSysIdent);
        assertThat(catalog.tableCache.asMap()).containsKey(branchIdent);
        assertThat(catalog.tableCache.asMap()).doesNotContainKey(branchSysIdent);

        catalog.dropTable(tableIdent, false);
        assertThat(catalog.tableCache.asMap()).doesNotContainKey(branchIdent);
        assertThatThrownBy(() -> catalog.getTable(branchIdent))
                .hasMessage("Table db.tbl$branch_b1 does not exist.");
        assertThatThrownBy(() -> catalog.getTable(branchSysIdent))
                .hasMessage("Table db.tbl$branch_b1 does not exist.");
    }

    @Test
    public void testDropBranchInvalidatesOnlyTargetBranch() throws Exception {
        Catalog wrapped = Mockito.mock(Catalog.class);
        TestableCachingCatalog catalog =
                new TestableCachingCatalog(wrapped, EXPIRATION_TTL, ticker);
        Identifier main = new Identifier("db", "orders");
        Identifier branch = new Identifier("db", "orders$branch_MAIN");
        Identifier other = new Identifier("db", "orders", "other");
        for (Identifier identifier : new Identifier[] {main, branch, other}) {
            when(wrapped.getTable(identifier)).thenReturn(Mockito.mock(Table.class));
            when(wrapped.listPartitions(identifier)).thenReturn(emptyList());
            catalog.getTable(identifier);
            catalog.listPartitions(identifier);
        }

        Catalog.BranchNotExistException mainFailure =
                new Catalog.BranchNotExistException(main, "main");
        Mockito.doThrow(mainFailure).when(wrapped).dropBranch(main, "main");
        assertThatThrownBy(() -> catalog.dropBranch(main, "main")).isSameAs(mainFailure);
        assertThat(catalog.tableCache().asMap()).containsKey(main);
        assertThat(catalog.partitionCache().asMap()).containsKey(main);

        BadRequestException failure = new BadRequestException("drop rejected");
        Mockito.doThrow(failure).doNothing().when(wrapped).dropBranch(main, "MAIN");
        assertThatThrownBy(() -> catalog.dropBranch(main, "MAIN")).isSameAs(failure);
        assertThat(catalog.tableCache().asMap()).containsOnlyKeys(main, other);
        assertThat(catalog.partitionCache().asMap()).containsOnlyKeys(main, other);
        RESTException timeout = new RESTException("HTTP 504");
        Mockito.doThrow(timeout).when(wrapped).createBranch(main, "MAIN", null);
        Mockito.doThrow(timeout).when(wrapped).createBranch(main, "MAIN", null, true);
        for (ThrowingCallable create :
                new ThrowingCallable[] {
                    () -> catalog.createBranch(main, "MAIN", null),
                    () -> catalog.createBranch(main, "MAIN", null, true)
                }) {
            catalog.getTable(branch);
            catalog.listPartitions(branch);
            assertThatThrownBy(create).isSameAs(timeout);
            assertThat(catalog.tableCache().asMap()).containsOnlyKeys(main, other);
            assertThat(catalog.partitionCache().asMap()).containsOnlyKeys(main, other);
        }

        catalog.getTable(branch);
        catalog.listPartitions(branch);

        when(wrapped.getTable(branch)).thenThrow(new Catalog.TableNotExistException(branch));
        when(wrapped.listPartitions(branch)).thenThrow(new Catalog.TableNotExistException(branch));
        catalog.dropBranch(main, "MAIN");

        assertThat(catalog.tableCache().asMap()).containsOnlyKeys(main, other);
        assertThat(catalog.partitionCache().asMap()).containsOnlyKeys(main, other);
        assertThatThrownBy(() -> catalog.getTable(branch))
                .isInstanceOf(Catalog.TableNotExistException.class);
        assertThatThrownBy(() -> catalog.listPartitions(branch))
                .isInstanceOf(Catalog.TableNotExistException.class);
        testDropBranchDuringPartitionLoad(false, false);
        testDropBranchDuringPartitionLoad(true, false);
        testDropBranchDuringPartitionLoad(true, true);
    }

    private void testDropBranchDuringPartitionLoad(boolean refresh, boolean invalidateTable)
            throws Exception {
        Catalog wrapped = Mockito.mock(Catalog.class);
        TestableCachingCatalog catalog =
                new TestableCachingCatalog(wrapped, EXPIRATION_TTL, ticker);
        Identifier main = new Identifier("db", "orders");
        Identifier audit = new Identifier("db", "orders", "audit");
        List<Partition> oldPartitions =
                singletonList(new Partition(singletonMap("pt", "old"), 0, 0, 0, 0, -1, false));
        List<Partition> newPartitions =
                singletonList(new Partition(singletonMap("pt", "new"), 0, 0, 0, 0, -1, false));
        if (refresh) {
            when(wrapped.listPartitions(audit)).thenReturn(oldPartitions);
            catalog.listPartitions(audit);
        }
        CountDownLatch loadStarted = new CountDownLatch(1);
        CountDownLatch releaseLoad = new CountDownLatch(1);
        when(wrapped.listPartitions(audit))
                .thenAnswer(
                        invocation -> {
                            loadStarted.countDown();
                            assertThat(releaseLoad.await(10, TimeUnit.SECONDS)).isTrue();
                            return oldPartitions;
                        })
                .thenReturn(newPartitions);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> pending =
                    executor.submit(
                            () -> {
                                if (refresh) {
                                    catalog.refreshPartitions(audit);
                                } else {
                                    catalog.listPartitions(audit);
                                }
                                return null;
                            });
            assertThat(loadStarted.await(10, TimeUnit.SECONDS)).isTrue();
            if (invalidateTable) {
                // Engine procedures delete the branch before explicitly invalidating the catalog.
                wrapped.dropBranch(main, "audit");
                catalog.invalidateTable(audit);
            } else {
                catalog.dropBranch(main, "audit");
            }
            wrapped.createBranch(main, "audit", null);
            assertThat(catalog.listPartitions(audit)).isEqualTo(newPartitions);
            releaseLoad.countDown();
            pending.get(10, TimeUnit.SECONDS);
            assertThat(catalog.listPartitions(audit)).isEqualTo(newPartitions);
            Mockito.verify(wrapped, Mockito.times(refresh ? 3 : 2)).listPartitions(audit);
        } finally {
            releaseLoad.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    public void testConcurrentGetTableLoadsTableOnce() throws Exception {
        Catalog wrapped = Mockito.mock(Catalog.class);
        CachingCatalog catalog = new CachingCatalog(wrapped, new Options());
        Identifier tableIdent = new Identifier("db", "tbl");
        Table table = Mockito.mock(Table.class);
        AtomicInteger loadCount = new AtomicInteger();
        CountDownLatch loadStarted = new CountDownLatch(1);
        CountDownLatch releaseLoad = new CountDownLatch(1);
        when(wrapped.getTable(tableIdent))
                .thenAnswer(
                        invocation -> {
                            loadCount.incrementAndGet();
                            loadStarted.countDown();
                            assertThat(releaseLoad.await(10, TimeUnit.SECONDS)).isTrue();
                            return table;
                        });

        int numThreads = 8;
        ExecutorService executor = Executors.newFixedThreadPool(numThreads);
        try {
            List<Future<Table>> futures = new ArrayList<>();
            for (int i = 0; i < numThreads; i++) {
                futures.add(executor.submit(() -> catalog.getTable(tableIdent)));
            }

            assertThat(loadStarted.await(10, TimeUnit.SECONDS)).isTrue();
            releaseLoad.countDown();

            for (Future<Table> future : futures) {
                assertThat(future.get(10, TimeUnit.SECONDS)).isSameAs(table);
            }
            assertThat(loadCount).hasValue(1);
        } finally {
            releaseLoad.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    public void testTableExpiresAfterInterval() throws Exception {
        TestableCachingCatalog catalog =
                new TestableCachingCatalog(this.catalog, EXPIRATION_TTL, ticker);

        Identifier tableIdent = new Identifier("db", "tbl");
        catalog.createTable(tableIdent, DEFAULT_TABLE_SCHEMA, false);
        Table table = catalog.getTable(tableIdent);

        // Ensure table is cached with full ttl remaining upon creation
        assertThat(catalog.tableCache().asMap()).containsKey(tableIdent);
        assertThat(catalog.remainingAgeFor(tableIdent)).isPresent().get().isEqualTo(EXPIRATION_TTL);

        ticker.advance(HALF_OF_EXPIRATION);
        assertThat(catalog.tableCache().asMap()).containsKey(tableIdent);
        assertThat(catalog.ageOf(tableIdent)).isPresent().get().isEqualTo(HALF_OF_EXPIRATION);

        ticker.advance(HALF_OF_EXPIRATION.plus(Duration.ofSeconds(10)));
        assertThat(catalog.tableCache().asMap()).doesNotContainKey(tableIdent);
        assertThat(catalog.getTable(tableIdent))
                .as("CachingCatalog should return a new instance after expiration")
                .isNotSameAs(table);
    }

    @Test
    public void testTableExpiresAfterWrite() throws Exception {
        TestableCachingCatalog catalog =
                new TestableCachingCatalog(
                        this.catalog, Duration.ofMinutes(5), Duration.ofMinutes(8), ticker);

        Identifier tableIdent = new Identifier("db", "tbl");
        catalog.createTable(tableIdent, DEFAULT_TABLE_SCHEMA, false);
        Table table = catalog.getTable(tableIdent);

        ticker.advance(Duration.ofMinutes(2));

        // refresh from get
        catalog.getTable(tableIdent);

        // not expire
        ticker.advance(Duration.ofMinutes(4));
        assertThat(catalog.tableCache().asMap()).containsKey(tableIdent);
        catalog.getTable(tableIdent);

        // advance 10 minutes to expire from write
        ticker.advance(HALF_OF_EXPIRATION.plus(Duration.ofSeconds(4)));
        assertThat(catalog.tableCache().asMap()).doesNotContainKey(tableIdent);
        assertThat(catalog.getTable(tableIdent))
                .as("CachingCatalog should return a new instance after expiration")
                .isNotSameAs(table);
    }

    @Test
    public void testCatalogExpirationTtlRefreshesAfterAccessViaCatalog() throws Exception {
        TestableCachingCatalog catalog =
                new TestableCachingCatalog(this.catalog, EXPIRATION_TTL, ticker);

        Identifier tableIdent = new Identifier("db", "tbl");
        catalog.createTable(tableIdent, DEFAULT_TABLE_SCHEMA, false);
        catalog.getTable(tableIdent);
        assertThat(catalog.tableCache().asMap()).containsKey(tableIdent);
        assertThat(catalog.ageOf(tableIdent)).isPresent().get().isEqualTo(Duration.ZERO);

        ticker.advance(HALF_OF_EXPIRATION);
        assertThat(catalog.tableCache().asMap()).containsKey(tableIdent);
        assertThat(catalog.ageOf(tableIdent)).isPresent().get().isEqualTo(HALF_OF_EXPIRATION);
        assertThat(catalog.remainingAgeFor(tableIdent))
                .isPresent()
                .get()
                .isEqualTo(HALF_OF_EXPIRATION);

        Duration oneMinute = Duration.ofMinutes(1L);
        ticker.advance(oneMinute);
        assertThat(catalog.tableCache().asMap()).containsKey(tableIdent);
        assertThat(catalog.ageOf(tableIdent))
                .isPresent()
                .get()
                .isEqualTo(HALF_OF_EXPIRATION.plus(oneMinute));
        assertThat(catalog.remainingAgeFor(tableIdent))
                .get()
                .isEqualTo(HALF_OF_EXPIRATION.minus(oneMinute));

        // Access the table via the catalog, which should refresh the TTL
        Table table = catalog.getTable(tableIdent);
        assertThat(catalog.ageOf(tableIdent)).get().isEqualTo(Duration.ZERO);
        assertThat(catalog.remainingAgeFor(tableIdent)).get().isEqualTo(EXPIRATION_TTL);

        ticker.advance(HALF_OF_EXPIRATION);
        assertThat(catalog.ageOf(tableIdent)).get().isEqualTo(HALF_OF_EXPIRATION);
        assertThat(catalog.remainingAgeFor(tableIdent)).get().isEqualTo(HALF_OF_EXPIRATION);
    }

    @Test
    public void testPartitionCache() throws Exception {
        TestableCachingCatalog catalog =
                new TestableCachingCatalog(this.catalog, EXPIRATION_TTL, ticker);

        Identifier tableIdent = new Identifier("db", "tbl");
        Schema schema =
                new Schema(
                        RowType.of(VarCharType.STRING_TYPE, VarCharType.STRING_TYPE).getFields(),
                        singletonList("f0"),
                        emptyList(),
                        Collections.emptyMap(),
                        "");
        catalog.createTable(tableIdent, schema, false);
        List<Partition> partitionEntryList = catalog.listPartitions(tableIdent);
        assertThat(catalog.partitionCache().asMap()).containsKey(tableIdent);
        catalog.invalidateTable(tableIdent);
        catalog.refreshPartitions(tableIdent);
        assertThat(catalog.partitionCache().asMap()).containsKey(tableIdent);
        List<Partition> partitionEntryListFromCache =
                catalog.partitionCache().getIfPresent(tableIdent);
        assertThat(partitionEntryListFromCache).isNotNull();
        assertThat(partitionEntryListFromCache).containsAll(partitionEntryList);
    }

    @Test
    public void testCreatePartitionsInvalidatesPartitionCache() throws Exception {
        Catalog wrapped = Mockito.mock(Catalog.class);
        TestableCachingCatalog catalog =
                new TestableCachingCatalog(wrapped, EXPIRATION_TTL, ticker);
        Identifier identifier = new Identifier("db", "tbl");
        Map<String, String> spec = singletonMap("dt", "20260717");
        Partition created = new Partition(spec, 0, 0, 0, 0, -1, false);
        when(wrapped.listPartitions(identifier)).thenReturn(emptyList(), singletonList(created));

        assertThat(catalog.listPartitions(identifier)).isEmpty();
        catalog.createPartitions(identifier, singletonList(spec));

        assertThat(catalog.listPartitions(identifier)).containsExactly(created);
    }

    @Test
    public void testCreatePartitionsWithIgnoreIfExistsInvalidatesPartitionCache() throws Exception {
        Catalog wrapped = Mockito.mock(Catalog.class);
        TestableCachingCatalog catalog =
                new TestableCachingCatalog(wrapped, EXPIRATION_TTL, ticker);
        Identifier identifier = new Identifier("db", "tbl");
        Map<String, String> spec = singletonMap("dt", "20260717");
        Partition created = new Partition(spec, 0, 0, 0, 0, -1, false);
        when(wrapped.listPartitions(identifier)).thenReturn(emptyList(), singletonList(created));

        assertThat(catalog.listPartitions(identifier)).isEmpty();
        catalog.createPartitions(identifier, singletonList(spec), false, null, false, null);

        assertThat(catalog.listPartitions(identifier)).containsExactly(created);
    }

    @Test
    public void testCreatePartitionsWithStatisticsForwardsAndInvalidatesPartitionCache()
            throws Exception {
        Catalog wrapped = Mockito.mock(Catalog.class);
        TestableCachingCatalog catalog =
                new TestableCachingCatalog(wrapped, EXPIRATION_TTL, ticker);
        Identifier identifier = new Identifier("db", "tbl");
        Map<String, String> spec = singletonMap("dt", "20260717");
        Partition created = new Partition(spec, 3, 300, 1, 1000, -1, false);
        List<PartitionStatistics> statistics =
                singletonList(new PartitionStatistics(spec, 3, 300, 1, 1000, -1));
        when(wrapped.listPartitions(identifier)).thenReturn(emptyList(), singletonList(created));

        assertThat(catalog.listPartitions(identifier)).isEmpty();
        catalog.createPartitions(identifier, singletonList(spec), true, statistics, false, null);

        // Dropping the forward would leave the statistics unreported and nothing else would say so.
        Mockito.verify(wrapped)
                .createPartitions(identifier, singletonList(spec), true, statistics, false, null);
        // A report changes what a partition holds, so the cached listing is stale after it.
        assertThat(catalog.listPartitions(identifier)).containsExactly(created);
    }

    @Test
    public void testCreatePartitionsWithOptionsForwardsAndInvalidatesPartitionCache()
            throws Exception {
        Catalog wrapped = Mockito.mock(Catalog.class);
        TestableCachingCatalog catalog =
                new TestableCachingCatalog(wrapped, EXPIRATION_TTL, ticker);
        Identifier identifier = new Identifier("db", "tbl");
        Map<String, String> spec = singletonMap("dt", "20260717");
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.PATH.key(), "file:/archive/dt=20260717");
        options.put("owner", "data-platform");
        List<Map<String, String>> partitionOptions = singletonList(options);
        Partition created = new Partition(spec, 0, 0, 0, 0, -1, false);
        when(wrapped.listPartitions(identifier)).thenReturn(emptyList(), singletonList(created));

        assertThat(catalog.listPartitions(identifier)).isEmpty();
        catalog.createPartitions(
                identifier, singletonList(spec), true, null, false, partitionOptions);

        Mockito.verify(wrapped)
                .createPartitions(
                        identifier, singletonList(spec), true, null, false, partitionOptions);
        assertThat(catalog.listPartitions(identifier)).containsExactly(created);
    }

    @Test
    public void testDeadlock() throws Exception {
        Catalog underlyCatalog = this.catalog;
        TestableCachingCatalog catalog =
                new TestableCachingCatalog(this.catalog, Duration.ofSeconds(1), ticker);
        int numThreads = 20;
        List<Identifier> createdTables = new ArrayList<>();
        for (int i = 0; i < numThreads; i++) {
            Identifier tableIdent = new Identifier("db", "tbl" + i);
            catalog.createTable(tableIdent, DEFAULT_TABLE_SCHEMA, false);
            createdTables.add(tableIdent);
        }

        Cache<Identifier, Table> cache = catalog.tableCache();
        AtomicInteger cacheGetCount = new AtomicInteger(0);
        AtomicInteger cacheCleanupCount = new AtomicInteger(0);
        ExecutorService executor = Executors.newFixedThreadPool(numThreads);
        for (int i = 0; i < numThreads; i++) {
            if (i % 2 == 0) {
                String table = "tbl" + i;
                executor.submit(
                        () -> {
                            ticker.advance(Duration.ofSeconds(2));
                            cache.get(
                                    new Identifier("db", table),
                                    identifier -> {
                                        try {
                                            return underlyCatalog.getTable(identifier);
                                        } catch (Catalog.TableNotExistException e) {
                                            throw new RuntimeException(e);
                                        }
                                    });
                            cacheGetCount.incrementAndGet();
                        });
            } else {
                executor.submit(
                        () -> {
                            ticker.advance(Duration.ofSeconds(2));
                            cache.cleanUp();
                            cacheCleanupCount.incrementAndGet();
                        });
            }
        }
        executor.awaitTermination(2, TimeUnit.SECONDS);
        assertThat(cacheGetCount).hasValue(numThreads / 2);
        assertThat(cacheCleanupCount).hasValue(numThreads / 2);

        executor.shutdown();
    }

    @Test
    public void testCachingCatalogRejectsExpirationIntervalOfZero() {
        Assertions.assertThatThrownBy(
                        () -> new TestableCachingCatalog(this.catalog, Duration.ZERO, ticker))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "When 'cache.expire-after-access' is set to negative or 0, the catalog cache should be disabled.");
    }

    @Test
    public void testInvalidateTableForChainedCachingCatalogs() throws Exception {
        TestableCachingCatalog wrappedCatalog =
                new TestableCachingCatalog(this.catalog, EXPIRATION_TTL, ticker);
        TestableCachingCatalog catalog =
                new TestableCachingCatalog(wrappedCatalog, EXPIRATION_TTL, ticker);
        Identifier tableIdent = new Identifier("db", "tbl");
        catalog.createTable(tableIdent, DEFAULT_TABLE_SCHEMA, false);
        catalog.getTable(tableIdent);
        assertThat(catalog.tableCache().asMap()).containsKey(tableIdent);
        catalog.dropTable(tableIdent, false);
        assertThat(catalog.tableCache().asMap()).doesNotContainKey(tableIdent);
        assertThat(wrappedCatalog.tableCache().asMap()).doesNotContainKey(tableIdent);
    }

    @Test
    public void testInvalidateTablePropagatesThroughChainedCachingCatalogs() throws Exception {
        Catalog wrapped = Mockito.mock(Catalog.class);
        CachingCatalog inner = new CachingCatalog(wrapped, new Options());
        CachingCatalog outer = new CachingCatalog(inner, new Options());
        Identifier identifier = Identifier.create("db", "t");
        Table original = Mockito.mock(Table.class);
        Table refreshed = Mockito.mock(Table.class);
        when(wrapped.getTable(identifier)).thenReturn(original, refreshed);

        assertThat(outer.getTable(identifier)).isSameAs(original);
        assertThat(inner.tableCache().asMap()).containsKey(identifier);

        outer.invalidateTable(identifier);

        assertThat(outer.tableCache().asMap()).doesNotContainKey(identifier);
        assertThat(inner.tableCache().asMap()).doesNotContainKey(identifier);
        Mockito.verify(wrapped).invalidateTable(identifier);
        Mockito.verify(wrapped).getTable(identifier);
        Mockito.verifyNoMoreInteractions(wrapped);
        assertThat(outer.getTable(identifier)).isSameAs(refreshed);
        Mockito.verify(wrapped, Mockito.times(2)).getTable(identifier);
    }

    public static Identifier[] sysTables(Identifier tableIdent) {
        return SystemTableLoader.SYSTEM_TABLES.stream()
                .map(type -> Identifier.fromString(tableIdent.getFullName() + "$" + type))
                .toArray(Identifier[]::new);
    }

    @Test
    public void testSnapshotCache() throws Exception {
        TestableCachingCatalog wrappedCatalog =
                new TestableCachingCatalog(this.catalog, EXPIRATION_TTL, ticker);
        Identifier tableIdent = new Identifier("db", "tbl");
        wrappedCatalog.createTable(tableIdent, DEFAULT_TABLE_SCHEMA, false);
        Table table = wrappedCatalog.getTable(tableIdent);

        // write
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(1, fromString("1"), fromString("1")));
            write.write(GenericRow.of(2, fromString("2"), fromString("2")));
            commit.commit(write.prepareCommit());
        }

        Snapshot snapshot = table.snapshot(1);
        assertThat(snapshot).isSameAs(table.snapshot(1));

        // copy
        Snapshot copied = table.copy(Collections.singletonMap("a", "b")).snapshot(1);
        assertThat(copied).isSameAs(snapshot);
    }

    @Test
    public void testManifestCache() throws Exception {
        innerTestManifestCache(Long.MAX_VALUE);
        assertThatThrownBy(() -> innerTestManifestCache(10))
                .hasRootCauseInstanceOf(FileNotFoundException.class);
    }

    private void innerTestManifestCache(long manifestCacheThreshold) throws Exception {
        Options options = new Options();
        options.set(CACHE_EXPIRE_AFTER_ACCESS, Duration.ofSeconds(10));
        options.set(CACHE_MANIFEST_SMALL_FILE_MEMORY, MemorySize.ofMebiBytes(1));
        options.set(
                CACHE_MANIFEST_SMALL_FILE_THRESHOLD, MemorySize.ofBytes(manifestCacheThreshold));
        options.set(CACHE_PARTITION_MAX_NUM, 0L);
        options.set(CACHE_SNAPSHOT_MAX_NUM_PER_TABLE, 10);
        Catalog catalog = new CachingCatalog(this.catalog, options);
        Identifier tableIdent = new Identifier("db", "tbl");
        catalog.dropTable(tableIdent, true);
        catalog.createTable(tableIdent, DEFAULT_TABLE_SCHEMA, false);

        // normal table
        Table table = catalog.getTable(tableIdent);
        writeTableForTestManifestCache(table);
        readTableForTestManifestCache(catalog, tableIdent);

        // fallback branch table
        tableIdent = new Identifier("db", "fallback_t");
        Schema fallbackSchema =
                new Schema(
                        Lists.newArrayList(
                                new DataField(0, "pk", DataTypes.INT()),
                                new DataField(1, "col1", DataTypes.STRING()),
                                new DataField(2, "col2", DataTypes.STRING())),
                        Collections.singletonList("col2"),
                        Collections.emptyList(),
                        new HashMap<>(),
                        "");
        catalog.createTable(tableIdent, fallbackSchema, false);
        table = catalog.getTable(tableIdent);
        table.createBranch("fallback");
        catalog.alterTable(
                tableIdent,
                SchemaChange.setOption(CoreOptions.SCAN_FALLBACK_BRANCH.key(), "fallback"),
                false);
        table = catalog.getTable(new Identifier("db", "fallback_t$branch_fallback"));
        writeTableForTestManifestCache(table);
        readTableForTestManifestCache(catalog, tableIdent);
    }

    private static void writeTableForTestManifestCache(Table table) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(1, fromString("1"), fromString("1")));
            write.write(GenericRow.of(2, fromString("2"), fromString("2")));
            commit.commit(write.prepareCommit());
        }
    }

    private void readTableForTestManifestCache(Catalog catalog, Identifier tableIdent)
            throws Catalog.TableNotExistException, IOException {
        Table table;
        for (int i = 0; i < 5; i++) {
            // test copy too
            table = catalog.getTable(tableIdent).copy(Collections.singletonMap("a", "b"));
            ReadBuilder readBuilder = table.newReadBuilder();
            TableScan scan = readBuilder.newScan();
            TableRead read = readBuilder.newRead();
            read.createReader(scan.plan()).forEachRemaining(r -> {});

            // delete manifest to validate cache
            if (i == 0) {
                Path manifestPath = new Path(table.options().get("path"), "manifest");
                assertThat(fileIO.exists(manifestPath)).isTrue();
                fileIO.deleteDirectoryQuietly(manifestPath);
            }
        }
    }

    @Test
    public void testManifestCacheOptions() {
        Options options = new Options();

        CachingCatalog caching = (CachingCatalog) CachingCatalog.tryToCreate(catalog, options);
        assertThat(caching.manifestCache.maxMemorySize())
                .isEqualTo(CACHE_MANIFEST_SMALL_FILE_MEMORY.defaultValue());
        assertThat(caching.manifestCache.maxElementSize())
                .isEqualTo(CACHE_MANIFEST_SMALL_FILE_THRESHOLD.defaultValue().getBytes());

        options.set(CACHE_MANIFEST_SMALL_FILE_MEMORY, MemorySize.ofMebiBytes(100));
        options.set(CACHE_MANIFEST_SMALL_FILE_THRESHOLD, MemorySize.ofBytes(100));
        caching = (CachingCatalog) CachingCatalog.tryToCreate(catalog, options);
        assertThat(caching.manifestCache.maxMemorySize()).isEqualTo(MemorySize.ofMebiBytes(100));
        assertThat(caching.manifestCache.maxElementSize()).isEqualTo(100);

        options.set(CACHE_MANIFEST_MAX_MEMORY, MemorySize.ofMebiBytes(256));
        caching = (CachingCatalog) CachingCatalog.tryToCreate(catalog, options);
        assertThat(caching.manifestCache.maxMemorySize()).isEqualTo(MemorySize.ofMebiBytes(256));
        assertThat(caching.manifestCache.maxElementSize()).isEqualTo(Long.MAX_VALUE);

        // soft values default to on and the manifest cache inherits the catalog idle TTL
        assertThat(caching.manifestCache.softValues()).isTrue();
        assertThat(caching.manifestCache.ttl()).isEqualTo(CACHE_EXPIRE_AFTER_ACCESS.defaultValue());

        // soft values can be turned off to opt into strong references; the cache still inherits
        // the catalog idle TTL
        options.set(CACHE_MANIFEST_SOFT_VALUES, false);
        caching = (CachingCatalog) CachingCatalog.tryToCreate(catalog, options);
        assertThat(caching.manifestCache.softValues()).isFalse();
        assertThat(caching.manifestCache.ttl()).isEqualTo(CACHE_EXPIRE_AFTER_ACCESS.defaultValue());
    }

    @Test
    public void testManifestSidecarCacheOptions() {
        Options options = new Options();
        CachingCatalog caching = new CachingCatalog(catalog, options);
        assertThat(CACHE_MANIFEST_SIDECAR_MAX_MEMORY.defaultValue())
                .isEqualTo(MemorySize.ofMebiBytes(64));
        assertThat(caching.manifestSidecarCache).isNotSameAs(caching.manifestCache);
        assertThat(caching.manifestSidecarCache.maxMemorySize())
                .isEqualTo(MemorySize.ofMebiBytes(64));
        assertThat(caching.manifestSidecarCache.maxElementSize())
                .isEqualTo(MemorySize.ofMebiBytes(64).getBytes());

        options.set(CACHE_MANIFEST_SIDECAR_MAX_MEMORY, MemorySize.ofMebiBytes(8));
        caching = new CachingCatalog(catalog, options);
        assertThat(caching.manifestSidecarCache).isNotSameAs(caching.manifestCache);
        assertThat(caching.manifestSidecarCache.maxMemorySize())
                .isEqualTo(MemorySize.ofMebiBytes(8));
        assertThat(caching.manifestSidecarCache.maxElementSize())
                .isEqualTo(MemorySize.ofMebiBytes(8).getBytes());
        assertThat(caching.manifestSidecarCache.ttl())
                .isEqualTo(CACHE_EXPIRE_AFTER_ACCESS.defaultValue());
        assertThat(caching.manifestSidecarCache.softValues()).isTrue();

        options.set(CACHE_MANIFEST_SMALL_FILE_MEMORY, MemorySize.ofBytes(0));
        options.set(CACHE_EXPIRE_AFTER_ACCESS, Duration.ofMinutes(2));
        options.set(CACHE_MANIFEST_SOFT_VALUES, false);
        caching = new CachingCatalog(catalog, options);
        assertThat(caching.manifestCache).isNull();
        assertThat(caching.manifestSidecarCache.maxMemorySize())
                .isEqualTo(MemorySize.ofMebiBytes(8));
        assertThat(caching.manifestSidecarCache.ttl()).isEqualTo(Duration.ofMinutes(2));
        assertThat(caching.manifestSidecarCache.softValues()).isFalse();

        options.set(CACHE_MANIFEST_SIDECAR_MAX_MEMORY, MemorySize.ofBytes(0));
        options.set(CACHE_MANIFEST_SMALL_FILE_MEMORY, MemorySize.ofMebiBytes(1));
        caching = new CachingCatalog(catalog, options);
        assertThat(caching.manifestCache).isNotNull();
        assertThat(caching.manifestSidecarCache).isSameAs(caching.manifestCache);

        options.set(CACHE_MANIFEST_SMALL_FILE_MEMORY, MemorySize.ofBytes(0));
        caching = new CachingCatalog(catalog, options);
        assertThat(caching.manifestCache).isNull();
        assertThat(caching.manifestSidecarCache).isNull();
    }

    @ParameterizedTest
    @ValueSource(strings = {"append", "primary-key", "data-evolution"})
    void testFileFormatMetadataReachesReaders(String mode) throws Exception {
        CachingCatalog caching = new CachingCatalog(catalog, new Options());
        Identifier id = Identifier.create("db", "cached_data");
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("col1", DataTypes.STRING())
                        .column("col2", DataTypes.STRING())
                        .option("file.format", "parquet");
        if ("primary-key".equals(mode)) {
            schema.primaryKey("pk").option("bucket", "1");
        } else if ("data-evolution".equals(mode)) {
            schema.option("row-tracking.enabled", "true").option("data-evolution.enabled", "true");
        }
        caching.createTable(id, schema.build(), false);
        FileStoreTable table = (FileStoreTable) caching.getTable(id);
        writeTableForTestManifestCache(table);
        assertThat(caching.fileFormatMetadataCache.retainedBytes()).isZero();
        long bytes = 0;
        for (int i = 0; i < 2; i++) {
            ReadBuilder read = table.copy(Collections.emptyMap()).newReadBuilder();
            List<Integer> ids = new ArrayList<>();
            read.newRead()
                    .createReader(read.newScan().plan())
                    .forEachRemaining(row -> ids.add(row.getInt(0)));
            assertThat(ids).containsExactlyInAnyOrder(1, 2);
            if (i == 0) {
                bytes = caching.fileFormatMetadataCache.retainedBytes();
                assertThat(bytes).isPositive();
            } else {
                assertThat(caching.fileFormatMetadataCache.retainedBytes()).isEqualTo(bytes);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({
        "false,interrupted-io",
        "true,interrupted-io",
        "false,plain-io",
        "true,plain-io",
        "false,read-buffer",
        "true,read-buffer"
    })
    void testCancelledSharedParquetMetadataLoadDoesNotAffectOtherReaders(
            boolean ignoreCorrupt, String failureType) throws Exception {
        IOException failure;
        switch (failureType) {
            case "read-buffer":
                failure =
                        new ReadBufferIOException(
                                "Read buffer failed", new IOException("Null IO stream"));
                break;
            case "plain-io":
                failure = new IOException("Aborted stream");
                break;
            default:
                failure = new InterruptedIOException("Cancelled Parquet read");
        }
        AtomicReference<Path> targetPath = new AtomicReference<>();
        AtomicBoolean interceptFirstOpen = new AtomicBoolean(false);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        LocalFileIO io =
                new LocalFileIO() {
                    @Override
                    public SeekableInputStream newInputStream(Path path) throws IOException {
                        if (path.equals(targetPath.get())
                                && interceptFirstOpen.compareAndSet(true, false)) {
                            started.countDown();
                            try {
                                assertThat(release.await(30, TimeUnit.SECONDS)).isTrue();
                            } catch (InterruptedException e) {
                                if (!(failure instanceof ReadBufferIOException)) {
                                    Thread.currentThread().interrupt();
                                }
                                throw failure;
                            }
                        }
                        return super.newInputStream(path);
                    }
                };
        FileStoreTable table = createPrimaryKeyParquetTable(io, ignoreCorrupt);
        DataSplit split = (DataSplit) table.newScan().plan().splits().get(0);
        DataFileMeta latest =
                split.dataFiles().stream().filter(f -> f.rowCount() == 2).findFirst().get();
        Path path = new Path(split.bucketPath(), latest.fileName());
        targetPath.set(path);
        interceptFirstOpen.set(true);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            AtomicReference<Thread> ownerThread = new AtomicReference<>();
            Future<List<GenericRow>> owner =
                    pool.submit(
                            () -> {
                                ownerThread.set(Thread.currentThread());
                                return readKeyValueRows(table, split);
                            });
            assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
            Future<List<GenericRow>> waiter = pool.submit(() -> readKeyValueRows(table, split));
            waitUtil(
                    () -> table.fileFormatMetadataCache().waitingReaders(path) == 1,
                    Duration.ofSeconds(10),
                    Duration.ofMillis(5));
            ownerThread.get().interrupt();
            assertThatThrownBy(() -> owner.get(10, TimeUnit.SECONDS)).hasCause(failure);
            assertThat(waiter.get(10, TimeUnit.SECONDS))
                    .containsExactlyInAnyOrder(GenericRow.of(1, 2), GenericRow.of(2, 2));
            assertThat(readKeyValueRows(table, split))
                    .containsExactlyInAnyOrder(GenericRow.of(1, 2), GenericRow.of(2, 2));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testSharedMetadataTimeoutDoesNotReturnStaleRows(boolean ignoreCorrupt) throws Exception {
        AtomicReference<Path> targetPath = new AtomicReference<>();
        AtomicBoolean interceptFirstOpen = new AtomicBoolean(false);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        LocalFileIO io =
                new LocalFileIO() {
                    @Override
                    public SeekableInputStream newInputStream(Path path) throws IOException {
                        if (path.equals(targetPath.get())
                                && interceptFirstOpen.compareAndSet(true, false)) {
                            started.countDown();
                            try {
                                assertThat(release.await(30, TimeUnit.SECONDS)).isTrue();
                            } catch (InterruptedException e) {
                                throw new InterruptedIOException();
                            }
                            throw new SocketTimeoutException("Simulated timeout");
                        }
                        return super.newInputStream(path);
                    }
                };
        FileStoreTable table = createPrimaryKeyParquetTable(io, ignoreCorrupt);
        DataSplit split = (DataSplit) table.newScan().plan().splits().get(0);
        DataFileMeta latest =
                split.dataFiles().stream().filter(f -> f.rowCount() == 2).findFirst().get();
        Path path = new Path(split.bucketPath(), latest.fileName());
        targetPath.set(path);
        interceptFirstOpen.set(true);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<List<GenericRow>> owner = pool.submit(() -> readKeyValueRows(table, split));
            assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
            Future<List<GenericRow>> waiter = pool.submit(() -> readKeyValueRows(table, split));
            waitUtil(
                    () -> table.fileFormatMetadataCache().waitingReaders(path) == 1,
                    Duration.ofSeconds(10),
                    Duration.ofMillis(5));
            release.countDown();
            assertThatThrownBy(() -> owner.get(10, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(SocketTimeoutException.class);
            assertThatThrownBy(() -> waiter.get(10, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(SocketTimeoutException.class);
            assertThat(readKeyValueRows(table, split))
                    .containsExactlyInAnyOrder(GenericRow.of(1, 2), GenericRow.of(2, 2));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testInterruptedMetadataWaiterFailsEvenWhenIgnoringCorruptFiles(boolean ignoreCorrupt)
            throws Exception {
        AtomicReference<Path> targetPath = new AtomicReference<>();
        AtomicBoolean interceptFirstOpen = new AtomicBoolean(false);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        LocalFileIO io =
                new LocalFileIO() {
                    @Override
                    public SeekableInputStream newInputStream(Path path) throws IOException {
                        if (path.equals(targetPath.get())
                                && interceptFirstOpen.compareAndSet(true, false)) {
                            started.countDown();
                            try {
                                assertThat(release.await(30, TimeUnit.SECONDS)).isTrue();
                            } catch (InterruptedException e) {
                                throw new InterruptedIOException();
                            }
                        }
                        return super.newInputStream(path);
                    }
                };
        FileStoreTable table = createPrimaryKeyParquetTable(io, ignoreCorrupt);
        DataSplit split = (DataSplit) table.newScan().plan().splits().get(0);
        DataFileMeta latest =
                split.dataFiles().stream().filter(f -> f.rowCount() == 2).findFirst().get();
        Path path = new Path(split.bucketPath(), latest.fileName());
        targetPath.set(path);
        interceptFirstOpen.set(true);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<List<GenericRow>> owner = pool.submit(() -> readKeyValueRows(table, split));
            assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
            AtomicReference<Thread> waiterThread = new AtomicReference<>();
            AtomicBoolean interruptedAfterFailure = new AtomicBoolean(false);
            Future<List<GenericRow>> waiter =
                    pool.submit(
                            () -> {
                                waiterThread.set(Thread.currentThread());
                                try {
                                    return readKeyValueRows(table, split);
                                } catch (IOException e) {
                                    interruptedAfterFailure.set(
                                            Thread.currentThread().isInterrupted());
                                    throw e;
                                }
                            });
            waitUtil(
                    () -> table.fileFormatMetadataCache().waitingReaders(path) == 1,
                    Duration.ofSeconds(10),
                    Duration.ofMillis(5));
            waiterThread.get().interrupt();
            assertThatThrownBy(() -> waiter.get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(InterruptedIOException.class);
            assertThat(interruptedAfterFailure).isTrue();
            release.countDown();
            assertThat(owner.get(10, TimeUnit.SECONDS))
                    .containsExactlyInAnyOrder(GenericRow.of(1, 2), GenericRow.of(2, 2));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testInterruptedByTimeoutDoesNotReturnStaleRows(boolean warmCache) throws Exception {
        AtomicReference<Path> targetPath = new AtomicReference<>();
        AtomicBoolean failNextOpen = new AtomicBoolean(false);
        LocalFileIO io =
                new LocalFileIO() {
                    @Override
                    public SeekableInputStream newInputStream(Path path) throws IOException {
                        if (path.equals(targetPath.get())
                                && failNextOpen.compareAndSet(true, false)) {
                            throw new InterruptedByTimeoutException();
                        }
                        return super.newInputStream(path);
                    }
                };
        FileStoreTable table = createPrimaryKeyParquetTable(io, true);
        DataSplit split = (DataSplit) table.newScan().plan().splits().get(0);
        DataFileMeta latest =
                split.dataFiles().stream().filter(f -> f.rowCount() == 2).findFirst().get();
        Path path = new Path(split.bucketPath(), latest.fileName());
        if (warmCache) {
            assertThat(readKeyValueRows(table, split))
                    .containsExactlyInAnyOrder(GenericRow.of(1, 2), GenericRow.of(2, 2));
            assertThat(table.fileFormatMetadataCache().retainedBytes()).isPositive();
        }
        targetPath.set(path);
        failNextOpen.set(true);
        if (warmCache) {
            assertThatThrownBy(() -> readKeyValueRows(table, split))
                    .hasRootCauseInstanceOf(InterruptedByTimeoutException.class);
        } else {
            assertThatThrownBy(() -> readKeyValueRows(table, split))
                    .isInstanceOf(InterruptedByTimeoutException.class);
        }
        assertThat(readKeyValueRows(table, split))
                .containsExactlyInAnyOrder(GenericRow.of(1, 2), GenericRow.of(2, 2));
    }

    @ParameterizedTest
    @CsvSource({
        "false,wrapped-timeout",
        "true,wrapped-timeout",
        "false,cancellation",
        "true,cancellation"
    })
    void testWrappedTimeoutDoesNotLeakOpenedStreamsInPrimaryKeyTable(
            boolean ignoreCorrupt, String failureType) throws Exception {
        RuntimeException failure =
                "wrapped-timeout".equals(failureType)
                        ? new UncheckedIOException(new SocketTimeoutException("wrapped timeout"))
                        : new CancellationException("cancelled");
        AtomicInteger parquetOpens = new AtomicInteger();
        AtomicReference<RuntimeException> injected = new AtomicReference<>();
        AtomicInteger openStreams = new AtomicInteger();
        AtomicInteger closedStreams = new AtomicInteger();
        LocalFileIO io =
                new LocalFileIO() {
                    @Override
                    public SeekableInputStream newInputStream(Path path) throws IOException {
                        if (path.getName().endsWith(".parquet")
                                && injected.get() != null
                                && parquetOpens.incrementAndGet() == 2) {
                            throw injected.getAndSet(null);
                        }
                        SeekableInputStream delegate = super.newInputStream(path);
                        if (path.getName().endsWith(".parquet")) {
                            openStreams.incrementAndGet();
                            return new SeekableInputStreamWrapper(delegate) {
                                private final AtomicBoolean closed = new AtomicBoolean(false);

                                @Override
                                public void close() throws IOException {
                                    if (closed.compareAndSet(false, true)) {
                                        closedStreams.incrementAndGet();
                                    }
                                    super.close();
                                }
                            };
                        }
                        return delegate;
                    }
                };
        FileStoreTable table = createPrimaryKeyParquetTable(io, ignoreCorrupt);
        DataSplit split = (DataSplit) table.newScan().plan().splits().get(0);
        injected.set(failure);
        assertThatThrownBy(() -> readKeyValueRows(table, split)).isSameAs(failure);
        assertThat(openStreams.get()).isPositive();
        assertThat(closedStreams.get()).isEqualTo(openStreams.get());
    }

    @ParameterizedTest
    @CsvSource({
        "false,socket-timeout",
        "true,socket-timeout",
        "false,wrapped-timeout",
        "true,wrapped-timeout"
    })
    void testTimeoutDoesNotLeakOpenedStreamsInDataEvolutionTable(
            boolean ignoreCorrupt, String failureType) throws Exception {
        Throwable failure =
                "socket-timeout".equals(failureType)
                        ? new SocketTimeoutException("timed out")
                        : new UncheckedIOException(new SocketTimeoutException("wrapped timeout"));
        AtomicInteger parquetOpens = new AtomicInteger();
        AtomicReference<Throwable> injected = new AtomicReference<>();
        AtomicInteger openStreams = new AtomicInteger();
        AtomicInteger closedStreams = new AtomicInteger();
        LocalFileIO io =
                new LocalFileIO() {
                    @Override
                    public SeekableInputStream newInputStream(Path path) throws IOException {
                        if (path.getName().endsWith(".parquet")
                                && injected.get() != null
                                && parquetOpens.incrementAndGet() == 2) {
                            Throwable toThrow = injected.getAndSet(null);
                            if (toThrow instanceof IOException) {
                                throw (IOException) toThrow;
                            }
                            throw (RuntimeException) toThrow;
                        }
                        SeekableInputStream delegate = super.newInputStream(path);
                        if (path.getName().endsWith(".parquet")) {
                            openStreams.incrementAndGet();
                            return new SeekableInputStreamWrapper(delegate) {
                                private final AtomicBoolean closed = new AtomicBoolean(false);

                                @Override
                                public void close() throws IOException {
                                    if (closed.compareAndSet(false, true)) {
                                        closedStreams.incrementAndGet();
                                    }
                                    super.close();
                                }
                            };
                        }
                        return delegate;
                    }
                };
        FileStoreTable readTable = createDataEvolutionParquetTable(io, ignoreCorrupt);
        DataSplit split = (DataSplit) readTable.newScan().plan().splits().get(0);
        assertThat(split.dataFiles()).hasSize(2);
        injected.set(failure);
        assertThatThrownBy(
                        () ->
                                readTable
                                        .newReadBuilder()
                                        .newRead()
                                        .createReader(split)
                                        .forEachRemaining(row -> {}))
                .isSameAs(failure);
        assertThat(openStreams.get()).isPositive();
        assertThat(closedStreams.get()).isEqualTo(openStreams.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"closed-by-interrupt", "async-close", "closed-channel"})
    void testClosedChannelSharedMetadataLoadDoesNotAffectOtherReaders(String failureType)
            throws Exception {
        IOException failure =
                "closed-by-interrupt".equals(failureType)
                        ? new ClosedByInterruptException()
                        : "async-close".equals(failureType)
                                ? new AsynchronousCloseException()
                                : new ClosedChannelException();
        AtomicReference<Path> targetPath = new AtomicReference<>();
        AtomicBoolean interceptFirstOpen = new AtomicBoolean(false);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        LocalFileIO io =
                new LocalFileIO() {
                    @Override
                    public SeekableInputStream newInputStream(Path path) throws IOException {
                        if (path.equals(targetPath.get())
                                && interceptFirstOpen.compareAndSet(true, false)) {
                            started.countDown();
                            try {
                                assertThat(release.await(30, TimeUnit.SECONDS)).isTrue();
                            } catch (InterruptedException e) {
                                throw new InterruptedIOException();
                            }
                            throw failure;
                        }
                        return super.newInputStream(path);
                    }
                };
        FileStoreTable table = createPrimaryKeyParquetTable(io, true);
        DataSplit split = (DataSplit) table.newScan().plan().splits().get(0);
        DataFileMeta latest =
                split.dataFiles().stream().filter(f -> f.rowCount() == 2).findFirst().get();
        Path path = new Path(split.bucketPath(), latest.fileName());
        targetPath.set(path);
        interceptFirstOpen.set(true);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<List<GenericRow>> owner = pool.submit(() -> readKeyValueRows(table, split));
            assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
            Future<List<GenericRow>> waiter = pool.submit(() -> readKeyValueRows(table, split));
            waitUtil(
                    () -> table.fileFormatMetadataCache().waitingReaders(path) == 1,
                    Duration.ofSeconds(10),
                    Duration.ofMillis(5));
            release.countDown();
            assertThatThrownBy(() -> owner.get(10, TimeUnit.SECONDS)).hasCause(failure);
            assertThat(waiter.get(10, TimeUnit.SECONDS))
                    .containsExactlyInAnyOrder(GenericRow.of(1, 2), GenericRow.of(2, 2));
            assertThat(readKeyValueRows(table, split))
                    .containsExactlyInAnyOrder(GenericRow.of(1, 2), GenericRow.of(2, 2));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    private static Throwable[] pruningFailures() {
        return new Throwable[] {
            new CancellationException("cancelled"),
            new InterruptedIOException("interrupted"),
            new AsynchronousCloseException(),
            new ReadBufferIOException("Read buffer failed", new IOException("Null IO stream"))
        };
    }

    @ParameterizedTest
    @MethodSource("pruningFailures")
    void testDataEvolutionStatsPruningPropagatesReadFailure(Throwable failure) throws Exception {
        AtomicReference<Throwable> injected = new AtomicReference<>();
        LocalFileIO io =
                new LocalFileIO() {
                    @Override
                    public SeekableInputStream newInputStream(Path path) throws IOException {
                        if (path.getName().endsWith(".parquet")) {
                            Throwable toThrow = injected.getAndSet(null);
                            if (toThrow instanceof IOException) {
                                throw (IOException) toThrow;
                            }
                            if (toThrow instanceof RuntimeException) {
                                throw (RuntimeException) toThrow;
                            }
                        }
                        return super.newInputStream(path);
                    }
                };
        FileStoreTable readTable = createDataEvolutionParquetTable(io, true);
        DataSplit split = (DataSplit) readTable.newScan().plan().splits().get(0);
        assertThat(split.dataFiles()).hasSize(2);
        Predicate filter = new PredicateBuilder(readTable.rowType()).equal(2, 200);

        injected.set(failure);
        assertThatThrownBy(
                        () ->
                                readTable
                                        .newReadBuilder()
                                        .withFilter(filter)
                                        .newRead()
                                        .createReader(split)
                                        .forEachRemaining(row -> {}))
                .isSameAs(failure);

        List<GenericRow> recovered = new ArrayList<>();
        readTable
                .newReadBuilder()
                .withFilter(filter)
                .newRead()
                .createReader(split)
                .forEachRemaining(
                        row ->
                                recovered.add(
                                        GenericRow.of(
                                                row.getInt(0), row.getInt(1), row.getInt(2))));
        assertThat(recovered).containsExactly(GenericRow.of(1, 10, 200));
    }

    private FileStoreTable createDataEvolutionParquetTable(FileIO io, boolean ignoreCorrupt)
            throws Exception {
        CachingCatalog caching =
                new CachingCatalog(new FileSystemCatalog(io, new Path(warehouse)), new Options());
        Identifier id = Identifier.create("db", "data_evolution_cache");
        caching.createTable(
                id,
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .option("file.format", "parquet")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .build(),
                false);
        FileStoreTable table = (FileStoreTable) caching.getTable(id);
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(1, 10, 100));
            commit.commit(write.prepareCommit());
        }
        // Write a second column file updating only column "b" aligned to firstRowId=0.
        RowType partialType = table.rowType().project(Collections.singletonList("b"));
        try (BatchTableWrite write = builder.newWrite().withWriteType(partialType);
                BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(200));
            List<CommitMessage> messages = write.prepareCommit();
            for (CommitMessage message : messages) {
                CommitMessageImpl impl = (CommitMessageImpl) message;
                List<DataFileMeta> updated =
                        impl.newFilesIncrement().newFiles().stream()
                                .map(f -> f.assignFirstRowId(0L))
                                .collect(Collectors.toList());
                impl.newFilesIncrement().newFiles().clear();
                impl.newFilesIncrement().newFiles().addAll(updated);
            }
            commit.commit(messages);
        }
        return table.copy(
                singletonMap(
                        CoreOptions.SCAN_IGNORE_CORRUPT_FILE.key(), String.valueOf(ignoreCorrupt)));
    }

    private FileStoreTable createPrimaryKeyParquetTable(FileIO io, boolean ignoreCorrupt)
            throws Exception {
        CachingCatalog caching =
                new CachingCatalog(new FileSystemCatalog(io, new Path(warehouse)), new Options());
        Identifier id = Identifier.create("db", "pk_parquet_cache");
        caching.createTable(
                id,
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("k")
                        .option("bucket", "1")
                        .option("file.format", "parquet")
                        .option("write-only", "true")
                        .build(),
                false);
        FileStoreTable table = (FileStoreTable) caching.getTable(id);
        for (int version = 1; version <= 2; version++) {
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite();
                    BatchTableCommit commit = builder.newCommit()) {
                write.write(GenericRow.of(1, version));
                if (version == 2) {
                    write.write(GenericRow.of(2, version));
                }
                commit.commit(write.prepareCommit());
            }
        }
        return table.copy(
                singletonMap(
                        CoreOptions.SCAN_IGNORE_CORRUPT_FILE.key(), String.valueOf(ignoreCorrupt)));
    }

    private static List<GenericRow> readKeyValueRows(Table table, DataSplit split)
            throws IOException {
        List<GenericRow> rows = new ArrayList<>();
        table.newReadBuilder()
                .newRead()
                .createReader(split)
                .forEachRemaining(row -> rows.add(GenericRow.of(row.getInt(0), row.getInt(1))));
        return rows;
    }

    @ParameterizedTest
    @CsvSource({
        "parquet,false",
        "parquet,true",
        "blob,false",
        "blob,true",
        "row,false",
        "row,true"
    })
    void testCachedMetadataDoesNotMaskLostFiles(String format, boolean cacheBlocks)
            throws Exception {
        LocalMemoryCacheManager blocks = new LocalMemoryCacheManager(4096, 4096);
        FileIO io = Mockito.spy(fileIO);
        FileIO wrapped =
                cacheBlocks
                        ? new CachingFileIO(io, blocks, Collections.singleton(FileType.DATA))
                        : io;
        CachingCatalog caching =
                new CachingCatalog(
                        new FileSystemCatalog(wrapped, new Path(warehouse)), new Options());
        Identifier id = Identifier.create("db", "lost_file");
        boolean blob = "blob".equals(format);
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .option("file.format", blob ? "parquet" : format);
        if (blob) {
            schema.column("data", DataTypes.BLOB())
                    .option("row-tracking.enabled", "true")
                    .option("data-evolution.enabled", "true");
        }
        caching.createTable(id, schema.build(), false);
        FileStoreTable table = (FileStoreTable) caching.getTable(id);
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.write(blob ? GenericRow.of(1, new BlobData(new byte[] {1})) : GenericRow.of(1));
            commit.commit(write.prepareCommit());
        }

        DataSplit split = (DataSplit) table.newScan().plan().splits().get(0);
        int column = blob ? 1 : 0;
        assertThat(countRows(table, split, column)).isOne();
        assertThat(caching.fileFormatMetadataCache.retainedBytes()).isPositive();
        String fileName =
                split.dataFiles().stream()
                        .filter(file -> file.fileFormat().equals(format))
                        .findFirst()
                        .get()
                        .fileName();
        Path path = new Path(split.bucketPath(), fileName);

        // Without either ignore option, a cache hit needs no extra existence check.
        Table metadataOnly =
                blob
                        ? table.copy(singletonMap(CoreOptions.BLOB_AS_DESCRIPTOR.key(), "true"))
                        : table;
        int[] projection = blob ? new int[] {column} : new int[0];
        Mockito.clearInvocations(io);
        assertThat(countRows(metadataOnly, split, projection)).isOne();
        Mockito.verify(io, Mockito.never()).exists(path);
        if (!"row".equals(format)) {
            Mockito.verify(io, Mockito.never()).newInputStream(path);
        }

        if (cacheBlocks) {
            // Evict the data blocks while retaining the memoized size and the format metadata.
            blocks.putBlock("other-file", 0, new byte[blocks.blockSize()]);
        }
        assertThat(fileIO.delete(path, false)).isTrue();

        Table ignoreLost =
                table.copy(singletonMap(CoreOptions.SCAN_IGNORE_LOST_FILE.key(), "true"));
        Table ignoreCorrupt =
                table.copy(singletonMap(CoreOptions.SCAN_IGNORE_CORRUPT_FILE.key(), "true"));
        assertThat(countRows(ignoreLost, split, column)).isZero();
        assertThatThrownBy(() -> countRows(ignoreCorrupt, split, column))
                .isInstanceOf(FileNotFoundException.class);

        Map<String, String> ignoreBoth = new HashMap<>();
        ignoreBoth.put(CoreOptions.SCAN_IGNORE_LOST_FILE.key(), "true");
        ignoreBoth.put(CoreOptions.SCAN_IGNORE_CORRUPT_FILE.key(), "true");
        assertThat(countRows(metadataOnly.copy(ignoreBoth), split, projection)).isZero();
    }

    private static int countRows(Table table, DataSplit split, int... projection)
            throws IOException {
        AtomicInteger count = new AtomicInteger();
        table.newReadBuilder()
                .withProjection(projection)
                .newRead()
                .createReader(split)
                .forEachRemaining(row -> count.incrementAndGet());
        return count.get();
    }

    @Test
    public void testReadCachesAreSharedWithinOneCatalog() throws Exception {
        CachingCatalog caching = new CachingCatalog(catalog, new Options());
        Identifier first = Identifier.create("db", "global_index_cache_1");
        Identifier second = Identifier.create("db", "global_index_cache_2");
        caching.createTable(first, DEFAULT_TABLE_SCHEMA, false);
        caching.createTable(second, DEFAULT_TABLE_SCHEMA, false);
        FileStoreTable table = (FileStoreTable) caching.getTable(first);
        assertThat(table.globalIndexCache()).isNotNull().isSameAs(caching.globalIndexCache);
        assertThat(((FileStoreTable) caching.getTable(second)).globalIndexCache())
                .isSameAs(caching.globalIndexCache);
        assertThat(table.copy(Collections.emptyMap()).globalIndexCache())
                .isSameAs(caching.globalIndexCache);

        assertThat(table.fileFormatMetadataCache()).isSameAs(caching.fileFormatMetadataCache);
        assertThat(((FileStoreTable) caching.getTable(second)).fileFormatMetadataCache())
                .isSameAs(caching.fileFormatMetadataCache);
        assertThat(table.copy(Collections.emptyMap()).fileFormatMetadataCache())
                .isSameAs(caching.fileFormatMetadataCache);
        assertThat(caching.fileFormatMetadataCache.maxBytes()).isEqualTo(64L << 20);
        assertThat(caching.globalIndexCache.metadata().maxBytes()).isEqualTo(32L << 20);
        assertThat(caching.globalIndexCache.content().maxBytes()).isEqualTo(128L << 20);

        CachingCatalog other = new CachingCatalog(catalog, new Options());
        assertThat(other.fileFormatMetadataCache).isNotSameAs(caching.fileFormatMetadataCache);
        assertThat(other.globalIndexCache.metadata())
                .isNotSameAs(caching.globalIndexCache.metadata());
        assertThat(other.globalIndexCache.content())
                .isNotSameAs(caching.globalIndexCache.content());

        Options options = new Options();
        options.set(CACHE_FILE_FORMAT_METADATA_MAX_SIZE, MemorySize.ofBytes(0));
        options.set(CACHE_GLOBAL_INDEX_METADATA_MAX_SIZE, MemorySize.ofBytes(0));
        options.set(CACHE_GLOBAL_INDEX_CONTENT_MAX_SIZE, MemorySize.ofKibiBytes(32));
        FileStoreTable configured =
                (FileStoreTable) new CachingCatalog(catalog, options).getTable(first);
        assertThat(configured.fileFormatMetadataCache().maxBytes()).isZero();
        assertThat(configured.globalIndexCache().metadata().maxBytes()).isZero();
        assertThat(configured.globalIndexCache().content().maxBytes()).isEqualTo(32L << 10);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testManifestSidecarCacheSharedAcrossTableCopies(boolean separate) throws Exception {
        Options options = new Options();
        options.set(CACHE_MANIFEST_SOFT_VALUES, false);
        options.set(
                CACHE_MANIFEST_SIDECAR_MAX_MEMORY,
                separate ? MemorySize.ofMebiBytes(1) : MemorySize.ofBytes(0));
        CachingCatalog caching = new CachingCatalog(catalog, options);
        Identifier id = Identifier.create("db", "sidecar_cache");
        caching.createTable(id, DEFAULT_TABLE_SCHEMA, false);
        caching.alterTable(
                id,
                SchemaChange.setOption(CoreOptions.MANIFEST_SIDECAR_ENABLED.key(), "true"),
                false);
        FileStoreTable table = (FileStoreTable) caching.getTable(id);
        assertThat(table.getManifestSidecarCache()).isSameAs(caching.manifestSidecarCache);
        writeTableForTestManifestCache(table);
        ManifestFileMeta meta =
                table.store()
                        .manifestListFactory()
                        .create()
                        .readDataManifests(table.latestSnapshot().get())
                        .get(0);
        PartitionPredicate partition = PartitionPredicate.ALWAYS_TRUE;
        assertThat(
                        table.store()
                                .manifestFileFactory()
                                .create()
                                .selectBlocks(meta, null, partition, null))
                .isNotNull();
        Path sidecar = new Path(table.location(), "manifest/" + ManifestSidecar.fileName(meta));
        assertThat(caching.manifestSidecarCache.getIfPresents(sidecar)).isNotNull();
        if (separate) {
            assertThat(caching.manifestCache.getIfPresents(sidecar)).isNull();
        } else {
            assertThat(caching.manifestCache.getIfPresents(sidecar)).isNotNull();
        }
        assertThat(caching.estimatedCacheSizes().manifestCacheSize())
                .isEqualTo(
                        caching.manifestCache.estimatedSize()
                                + (separate ? caching.manifestSidecarCache.estimatedSize() : 0));
        assertThat(caching.estimatedCacheSizes().manifestCacheBytes())
                .isEqualTo(
                        caching.manifestCache.totalCacheBytes()
                                + (separate ? caching.manifestSidecarCache.totalCacheBytes() : 0));

        // A copied table and a new ManifestFile must reuse cached bytes even after the file is
        // gone.
        fileIO.delete(sidecar, false);
        for (FileStoreTable copy :
                new FileStoreTable[] {
                    table.copy(singletonMap("a", "b")),
                    table.copy(table.schema()),
                    (FileStoreTable) caching.getTable(id)
                }) {
            assertThat(copy.getManifestSidecarCache()).isSameAs(caching.manifestSidecarCache);
            assertThat(
                            copy.store()
                                    .manifestFileFactory()
                                    .create()
                                    .selectBlocks(meta, null, partition, null))
                    .isNotNull();
        }
    }

    @Test
    public void testManifestSidecarCachePropagatesToFallbackTable() throws Exception {
        CachingCatalog caching = new CachingCatalog(catalog, new Options());
        Identifier id = Identifier.create("db", "sidecar_fallback");
        caching.createTable(id, DEFAULT_TABLE_SCHEMA, false);
        caching.getTable(id).createBranch("fallback");
        caching.alterTable(
                id,
                SchemaChange.setOption(CoreOptions.SCAN_FALLBACK_BRANCH.key(), "fallback"),
                false);
        FallbackReadFileStoreTable table = (FallbackReadFileStoreTable) caching.getTable(id);
        for (FallbackReadFileStoreTable copy :
                new FallbackReadFileStoreTable[] {
                    table, (FallbackReadFileStoreTable) table.copy(singletonMap("a", "b"))
                }) {
            assertThat(copy.getManifestSidecarCache()).isSameAs(caching.manifestSidecarCache);
            assertThat(copy.wrapped().getManifestSidecarCache())
                    .isSameAs(caching.manifestSidecarCache);
            assertThat(copy.other().getManifestSidecarCache())
                    .isSameAs(caching.manifestSidecarCache);
        }
    }
}
