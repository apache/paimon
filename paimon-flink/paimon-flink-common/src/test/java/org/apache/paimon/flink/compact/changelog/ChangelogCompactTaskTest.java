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

package org.apache.paimon.flink.compact.changelog;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.StreamDataTableScan;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.CloseableIterator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

/** Tests for {@link ChangelogCompactTask}. */
public class ChangelogCompactTaskTest {

    @TempDir java.nio.file.Path tempDir;

    @Test
    public void testExceptionWhenRead() throws Exception {
        FileSystemCatalog catalog =
                new FileSystemCatalog(LocalFileIO.create(), new Path(tempDir.toString()));
        catalog.createDatabase("default", false);
        catalog.createTable(
                Identifier.create("default", "T"),
                new Schema(
                        Arrays.asList(
                                new DataField(0, "k", DataTypes.INT()),
                                new DataField(1, "v", DataTypes.INT())),
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        new HashMap<>(),
                        ""),
                false);

        Map<Integer, List<DataFileMeta>> files = new HashMap<>();
        files.put(
                0,
                Collections.singletonList(
                        DataFileMeta.forAppend(
                                "unexisting-file",
                                128,
                                0,
                                SimpleStats.EMPTY_STATS,
                                0,
                                0,
                                1,
                                Collections.emptyList(),
                                null,
                                null,
                                null,
                                null,
                                null,
                                null)));
        ChangelogCompactTask task =
                new ChangelogCompactTask(1, BinaryRow.EMPTY_ROW, 1, files, new HashMap<>());
        assertThatThrownBy(
                        () ->
                                task.doCompact(
                                        (FileStoreTable)
                                                catalog.getTable(Identifier.create("default", "T")),
                                        Executors.newFixedThreadPool(1),
                                        MemorySize.ofMebiBytes(64)))
                .isInstanceOf(FileNotFoundException.class)
                .hasMessageContaining("unexisting-file");
    }

    @Test
    public void testManyExternalPaths() throws Exception {
        String warehouse = tempDir.toString() + "/warehouse";
        FileSystemCatalog catalog =
                new FileSystemCatalog(LocalFileIO.create(), new Path(warehouse));
        catalog.createDatabase("default", false);

        List<String> externalPaths = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            String path = "file://" + tempDir.toString() + "/external" + i;
            externalPaths.add(path);
        }

        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "2");
        options.put(
                CoreOptions.CHANGELOG_PRODUCER.key(),
                CoreOptions.ChangelogProducer.INPUT.toString());
        String startTime = String.valueOf(System.currentTimeMillis());
        options.put(CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(), String.join(",", externalPaths));
        options.put(
                CoreOptions.DATA_FILE_EXTERNAL_PATHS_STRATEGY.key(),
                CoreOptions.ExternalPathStrategy.ROUND_ROBIN.toString());
        catalog.createTable(
                Identifier.create("default", "T"),
                new Schema(
                        Arrays.asList(
                                new DataField(0, "k", DataTypes.INT()),
                                new DataField(1, "v", DataTypes.INT())),
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        options,
                        ""),
                false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(Identifier.create("default", "T"));
        int numRecords = 10;

        Map<Integer, List<DataFileMeta>> files = new HashMap<>();
        TableWriteImpl<?> write = table.newWrite("test");
        for (int i = 0; i < numRecords; i++) {
            write.write(GenericRow.of(i, i * 10));
            for (CommitMessage message : write.prepareCommit(false, 1)) {
                CommitMessageImpl casted = (CommitMessageImpl) message;
                files.computeIfAbsent(message.bucket(), k -> new ArrayList<>())
                        .addAll(casted.newFilesIncrement().changelogFiles());
            }
        }
        write.close();

        List<Path> inputFiles = new ArrayList<>();
        for (Map.Entry<Integer, List<DataFileMeta>> entry : files.entrySet()) {
            DataFilePathFactory pathFactory =
                    table.store()
                            .pathFactory()
                            .createDataFilePathFactory(BinaryRow.EMPTY_ROW, entry.getKey());
            for (DataFileMeta file : entry.getValue()) {
                inputFiles.add(pathFactory.toPath(file));
            }
        }
        for (Path file : inputFiles) {
            assertThat(table.fileIO().exists(file)).isTrue();
        }

        ChangelogCompactTask task =
                new ChangelogCompactTask(1, BinaryRow.EMPTY_ROW, 2, files, new HashMap<>());

        List<CommitMessage> messages =
                task.doCompact(table, Executors.newFixedThreadPool(1), MemorySize.ofMebiBytes(64))
                        .stream()
                        .map(c -> (CommitMessageImpl) c.commitMessage())
                        .collect(Collectors.toList());
        for (Path file : inputFiles) {
            assertThat(table.fileIO().exists(file)).isFalse();
        }

        TableCommitImpl commit = table.newCommit("test");
        commit.commit(messages);
        commit.close();

        StreamDataTableScan scan =
                table.copy(
                                Collections.singletonMap(
                                        CoreOptions.SCAN_TIMESTAMP_MILLIS.key(), startTime))
                        .newStreamScan();
        List<String> actual = new ArrayList<>();
        while (actual.size() < numRecords) {
            TableScan.Plan plan = scan.plan();
            CloseableIterator<InternalRow> it =
                    new RecordReaderIterator<>(table.newRead().createReader(plan));
            while (it.hasNext()) {
                InternalRow row = it.next();
                actual.add(String.format("(%d, %d)", row.getInt(0), row.getInt(1)));
            }
        }

        List<String> expected = new ArrayList<>();
        for (int i = 0; i < numRecords; i++) {
            expected.add(String.format("(%d, %d)", i, i * 10));
        }
        assertThat(actual).hasSameElementsAs(expected);
    }

    @ParameterizedTest
    @EnumSource(FailureMode.class)
    public void testFailureAndRetry(FailureMode mode) throws Exception {
        FailingFileIO fileIO = new FailingFileIO(mode);
        try (FileSystemCatalog catalog =
                new FileSystemCatalog(fileIO, new Path(tempDir.toString()))) {
            catalog.createDatabase("default", false);
            Map<String, String> options = new HashMap<>();
            options.put(CoreOptions.BUCKET.key(), "1");
            options.put(
                    CoreOptions.CHANGELOG_PRODUCER.key(),
                    CoreOptions.ChangelogProducer.INPUT.toString());
            options.put(CoreOptions.FILE_FORMAT.key(), "avro");
            Identifier identifier = Identifier.create("default", "T");
            catalog.createTable(
                    identifier,
                    new Schema(
                            Arrays.asList(
                                    new DataField(0, "k", DataTypes.INT()),
                                    new DataField(1, "v", DataTypes.INT())),
                            Collections.emptyList(),
                            Collections.singletonList("k"),
                            options,
                            ""),
                    false);
            FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
            Map<Integer, List<DataFileMeta>> files = new HashMap<>();
            try (TableWriteImpl<?> write = table.newWrite("test")) {
                for (int i = 0; i < 2; i++) {
                    write.write(GenericRow.of(i, i * 10));
                    for (CommitMessage message : write.prepareCommit(false, 1)) {
                        files.computeIfAbsent(message.bucket(), k -> new ArrayList<>())
                                .addAll(
                                        ((CommitMessageImpl) message)
                                                .newFilesIncrement()
                                                .changelogFiles());
                    }
                }
            }
            assertThat(files).hasSize(1);
            assertThat(files.get(0)).hasSize(2);
            DataFilePathFactory pathFactory =
                    table.store().pathFactory().createDataFilePathFactory(BinaryRow.EMPTY_ROW, 0);
            List<Path> inputs =
                    files.get(0).stream().map(pathFactory::toPath).collect(Collectors.toList());
            fileIO.failingReadPath = inputs.get(1);
            for (Path input : inputs) {
                assertThat(fileIO.exists(input)).isTrue();
            }

            ChangelogCompactTask task =
                    new ChangelogCompactTask(
                            1, BinaryRow.EMPTY_ROW, 1, files, Collections.emptyMap());
            ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                Throwable thrown =
                        catchThrowable(
                                () -> task.doCompact(table, executor, MemorySize.ofMebiBytes(1)));
                assertThat(thrown).isInstanceOf(IOException.class);
                if (mode == FailureMode.FALSE || mode == FailureMode.TARGET_EXISTS) {
                    assertThat(thrown)
                            .hasMessageContaining(fileIO.source.toString())
                            .hasMessageContaining(fileIO.target.toString());
                } else {
                    assertThat(thrown).isSameAs(fileIO.failure);
                }
                assertThat(fileIO.source).isNotNull();
                assertThat(fileIO.outputClosed).isTrue();
                assertThat(fileIO.exists(fileIO.source)).isFalse();
                for (Path input : inputs) {
                    assertThat(fileIO.exists(input)).isTrue();
                }
                Path failedTarget = fileIO.target;
                if (failedTarget != null) {
                    assertThat(fileIO.exists(failedTarget))
                            .isEqualTo(mode == FailureMode.TARGET_EXISTS);
                }
                if (mode == FailureMode.TARGET_EXISTS) {
                    assertThat(fileIO.readFileUtf8(failedTarget)).isEqualTo("existing changelog");
                }

                fileIO.failing = false;
                List<CommitMessage> messages =
                        task.doCompact(table, executor, MemorySize.ofMebiBytes(1)).stream()
                                .map(c -> (CommitMessageImpl) c.commitMessage())
                                .collect(Collectors.toList());
                assertThat(messages).hasSize(1);
                for (Path input : inputs) {
                    assertThat(fileIO.exists(input)).isFalse();
                }
                if (mode == FailureMode.TARGET_EXISTS) {
                    assertThat(fileIO.readFileUtf8(failedTarget)).isEqualTo("existing changelog");
                }
                try (TableCommitImpl commit = table.newCommit("test")) {
                    commit.commit(messages);
                }
                List<String> actual = new ArrayList<>();
                StreamDataTableScan scan = table.newStreamScan();
                scan.restore(1L);
                try (CloseableIterator<InternalRow> rows =
                        new RecordReaderIterator<>(table.newRead().createReader(scan.plan()))) {
                    while (rows.hasNext()) {
                        InternalRow row = rows.next();
                        actual.add(row.getInt(0) + "," + row.getInt(1));
                    }
                }
                assertThat(actual).containsExactlyInAnyOrder("0,0", "1,10");
            } finally {
                executor.shutdownNow();
            }
        }
    }

    private enum FailureMode {
        FALSE,
        TARGET_EXISTS,
        RENAME,
        READ,
        WRITE,
        CLOSE
    }

    private static class FailingFileIO extends LocalFileIO {

        private final FailureMode mode;
        private final IOException failure = new IOException("Injected failure");
        private boolean failing = true;
        private Path failingReadPath;
        private Path source;
        private Path target;
        private boolean outputClosed;

        private FailingFileIO(FailureMode mode) {
            this.mode = mode;
        }

        @Override
        public SeekableInputStream newInputStream(Path path) throws IOException {
            if (failing && mode == FailureMode.READ && path.equals(failingReadPath)) {
                throw failure;
            }
            return super.newInputStream(path);
        }

        @Override
        public PositionOutputStream newOutputStream(Path path, boolean overwrite)
                throws IOException {
            PositionOutputStream out = super.newOutputStream(path, overwrite);
            if (!path.getName().startsWith("tmp-compacted-changelog-")) {
                return out;
            }
            source = path;
            outputClosed = false;
            PositionOutputStream tracked = spy(out);
            if (failing && mode == FailureMode.WRITE) {
                doThrow(failure).when(tracked).write(any(byte[].class));
            }
            doAnswer(
                            invocation -> {
                                invocation.callRealMethod();
                                outputClosed = true;
                                if (failing && mode == FailureMode.CLOSE) {
                                    throw failure;
                                }
                                return null;
                            })
                    .when(tracked)
                    .close();
            return tracked;
        }

        @Override
        public boolean rename(Path src, Path dst) throws IOException {
            if (!src.getName().startsWith("tmp-compacted-changelog-")) {
                return super.rename(src, dst);
            }
            target = dst;
            if (failing && mode == FailureMode.RENAME) {
                throw failure;
            }
            if (failing && mode == FailureMode.FALSE) {
                return false;
            }
            if (failing && mode == FailureMode.TARGET_EXISTS) {
                writeFile(dst, "existing changelog", false);
            }
            return super.rename(src, dst);
        }
    }
}
