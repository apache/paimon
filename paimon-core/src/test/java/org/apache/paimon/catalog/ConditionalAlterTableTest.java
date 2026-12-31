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

import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for applying schema changes only if the table is still at an expected schema version. */
class ConditionalAlterTableTest {

    private static final Identifier TABLE = Identifier.create("test_db", "test_table");

    @TempDir java.nio.file.Path warehouse;

    @Test
    void testMatchingSchemaIdCommits() throws Exception {
        try (FileSystemCatalog catalog = catalog(LocalFileIO.create())) {
            FileStoreTable table = createTable(catalog);

            boolean applied =
                    catalog.alterTableIfSchemaIdMatches(
                            TABLE, table.schema().id(), addColumn("added"));

            assertThat(applied).isTrue();
            FileStoreTable updated = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(updated.schema().id()).isEqualTo(table.schema().id() + 1);
            assertThat(updated.schema().fieldNames()).containsExactly("id", "value", "added");
        }
    }

    @Test
    void testStaleSchemaIdLeavesTableUntouched() throws Exception {
        try (FileSystemCatalog catalog = catalog(LocalFileIO.create())) {
            long staleId = createTable(catalog).schema().id();
            catalog.alterTable(TABLE, addColumn("other"), false);

            boolean applied =
                    catalog.alterTableIfSchemaIdMatches(TABLE, staleId, addColumn("added"));

            assertThat(applied).isFalse();
            FileStoreTable current = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(current.schema().id()).isEqualTo(staleId + 1);
            assertThat(current.schema().fieldNames()).containsExactly("id", "value", "other");
        }
    }

    @Test
    void testLostPublishRaceIsAConflict() throws Exception {
        RacingFileIO fileIO = new RacingFileIO(false, false);
        try (FileSystemCatalog catalog = catalog(fileIO)) {
            FileStoreTable table = createTable(catalog);
            fileIO.raceOnNextWrite(() -> competingAdd("other"));

            boolean applied =
                    catalog.alterTableIfSchemaIdMatches(
                            TABLE, table.schema().id(), addColumn("added"));

            assertThat(applied).isFalse();
            FileStoreTable current = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(current.schema().id()).isEqualTo(table.schema().id() + 1);
            assertThat(current.schema().fieldNames()).containsExactly("id", "value", "other");
        }
    }

    @Test
    void testFailureAfterPublishingIsNotReportedAsConflict() throws Exception {
        RacingFileIO fileIO = new RacingFileIO(false, true);
        try (FileSystemCatalog catalog = catalog(fileIO)) {
            FileStoreTable table = createTable(catalog);
            fileIO.failOnNextWrite();

            assertThatThrownBy(
                            () ->
                                    catalog.alterTableIfSchemaIdMatches(
                                            TABLE, table.schema().id(), addColumn("added")))
                    .isInstanceOf(RuntimeException.class)
                    .hasRootCauseInstanceOf(IOException.class);

            // This writer published its version before failing, so the failure must not be
            // reported as "nothing was applied".
            FileStoreTable current = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(current.schema().id()).isEqualTo(table.schema().id() + 1);
            assertThat(current.schema().fieldNames()).containsExactly("id", "value", "added");
        }
    }

    @Test
    void testFailureBeforePublishingIsNotReportedAsConflict() throws Exception {
        RacingFileIO fileIO = new RacingFileIO(true, false);
        try (FileSystemCatalog catalog = catalog(fileIO)) {
            FileStoreTable table = createTable(catalog);
            fileIO.raceOnNextWrite(() -> competingAdd("other"));

            assertThatThrownBy(
                            () ->
                                    catalog.alterTableIfSchemaIdMatches(
                                            TABLE, table.schema().id(), addColumn("added")))
                    .isInstanceOf(RuntimeException.class)
                    .hasRootCauseInstanceOf(IOException.class);

            FileStoreTable current = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(current.schema().id()).isEqualTo(table.schema().id() + 1);
            assertThat(current.schema().fieldNames()).containsExactly("id", "value", "other");
        }
    }

    @Test
    void testUnchangedChangesSucceedWithoutNewVersion() throws Exception {
        try (FileSystemCatalog catalog = catalog(LocalFileIO.create())) {
            createTable(catalog);
            catalog.alterTable(
                    TABLE,
                    Collections.singletonList(SchemaChange.setOption("custom.option", "v")),
                    false);
            FileStoreTable table = (FileStoreTable) catalog.getTable(TABLE);

            boolean applied =
                    catalog.alterTableIfSchemaIdMatches(
                            TABLE,
                            table.schema().id(),
                            Collections.singletonList(
                                    SchemaChange.setOption("custom.option", "v")));

            assertThat(applied).isTrue();
            assertThat(((FileStoreTable) catalog.getTable(TABLE)).schema().id())
                    .isEqualTo(table.schema().id());
        }
    }

    @Test
    void testCachingCatalogPassesThroughAndInvalidates() throws Exception {
        try (FileSystemCatalog fileSystemCatalog = catalog(LocalFileIO.create())) {
            createTable(fileSystemCatalog);
            CachingCatalog catalog = new CachingCatalog(fileSystemCatalog, new Options());

            FileStoreTable cached = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(
                            catalog.alterTableIfSchemaIdMatches(
                                    TABLE, cached.schema().id(), addColumn("added")))
                    .isTrue();
            assertThat(((FileStoreTable) catalog.getTable(TABLE)).schema().fieldNames())
                    .containsExactly("id", "value", "added");

            // A conflict must not leave a stale cached table behind either.
            fileSystemCatalog.alterTable(TABLE, addColumn("other"), false);
            assertThat(
                            catalog.alterTableIfSchemaIdMatches(
                                    TABLE, cached.schema().id() + 1, addColumn("third")))
                    .isFalse();
            assertThat(((FileStoreTable) catalog.getTable(TABLE)).schema().fieldNames())
                    .containsExactly("id", "value", "added", "other");
        }
    }

    private FileSystemCatalog catalog(org.apache.paimon.fs.FileIO fileIO) throws Exception {
        FileSystemCatalog catalog = new FileSystemCatalog(fileIO, new Path(warehouse.toUri()));
        catalog.createDatabase(TABLE.getDatabaseName(), false);
        return catalog;
    }

    private static FileStoreTable createTable(Catalog catalog) throws Exception {
        catalog.createTable(
                TABLE,
                Schema.newBuilder()
                        .column("id", DataTypes.INT().notNull())
                        .column("value", DataTypes.STRING())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .build(),
                false);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private static List<SchemaChange> addColumn(String name) {
        return Collections.singletonList(SchemaChange.addColumn(name, DataTypes.INT()));
    }

    private void competingAdd(String name) {
        try (FileSystemCatalog competing =
                new FileSystemCatalog(LocalFileIO.create(), new Path(warehouse.toUri()))) {
            competing.alterTable(TABLE, addColumn(name), false);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * A {@link LocalFileIO} which lets another writer publish a schema version right before this
     * writer publishes its own, and which can fail before or after this writer publishes, so the
     * lost-publish and failed-publish windows are deterministic.
     */
    private static class RacingFileIO extends LocalFileIO {

        private static final long serialVersionUID = 1L;

        private final boolean failBeforeWrite;
        private final boolean failAfterWrite;
        private final AtomicBoolean armed = new AtomicBoolean();
        private final AtomicReference<Runnable> competing = new AtomicReference<>();

        private RacingFileIO(boolean failBeforeWrite, boolean failAfterWrite) {
            this.failBeforeWrite = failBeforeWrite;
            this.failAfterWrite = failAfterWrite;
        }

        private void raceOnNextWrite(Runnable competingAlter) {
            competing.set(competingAlter);
            armed.set(true);
        }

        private void failOnNextWrite() {
            competing.set(null);
            armed.set(true);
        }

        @Override
        public boolean tryToWriteAtomic(Path path, String content) throws IOException {
            if (!armed.compareAndSet(true, false)) {
                return super.tryToWriteAtomic(path, content);
            }
            Runnable competingAlter = competing.get();
            if (competingAlter != null) {
                competingAlter.run();
            }
            if (failBeforeWrite) {
                throw new IOException("Simulated failure before publishing.");
            }
            boolean written = super.tryToWriteAtomic(path, content);
            if (failAfterWrite) {
                throw new IOException("Simulated failure after publishing.");
            }
            return written;
        }
    }
}
