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

package org.apache.paimon.table.sink;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.SchemaValidation;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link CoreOptions#WRITE_PREPARE_COMMIT_PARALLELISM}. */
public class PrepareCommitParallelismTest {

    private static final RowType ROW_TYPE =
            RowType.of(
                    new DataType[] {DataTypes.INT(), DataTypes.INT(), DataTypes.BIGINT()},
                    new String[] {"pt", "k", "v"});

    private static final int NUM_PARTITIONS = 3;
    private static final int NUM_BUCKETS = 8;
    private static final int NUM_KEYS = 200;

    @TempDir java.nio.file.Path tempDir;

    @Test
    public void testSameCommitMessagesAsSequential() throws Exception {
        List<String> sequential = writeAndDescribe("sequential", 1, new SlowCloseFileIO(0, -1));
        List<String> parallel = writeAndDescribe("parallel", 4, new SlowCloseFileIO(0, -1));

        assertThat(sequential).isNotEmpty();
        assertThat(parallel).isEqualTo(sequential);
    }

    @Test
    public void testClosesOverlapButStayBounded() throws Exception {
        int parallelism = 3;
        SlowCloseFileIO fileIO = new SlowCloseFileIO(30, -1);

        List<String> messages = writeAndDescribe("bounded", parallelism, fileIO);

        assertThat(messages).hasSize(NUM_PARTITIONS * NUM_BUCKETS);
        assertThat(fileIO.maxConcurrentCloses.get())
                .isGreaterThan(1)
                .isLessThanOrEqualTo(parallelism);
    }

    @Test
    public void testFailedCloseFailsPrepareCommit() throws Exception {
        // the 5th file that is closed fails
        SlowCloseFileIO fileIO = new SlowCloseFileIO(5, 5);
        FileStoreTable table = createTable("failing", 4, fileIO);
        TableWriteImpl<?> write = table.newWrite(UUID.randomUUID().toString());
        writeRecords(write);

        assertThatThrownBy(() -> write.prepareCommit(false, 0))
                .hasRootCauseMessage("injected close failure");

        // closing the writer after a failure must not hang or throw
        write.close();

        // Only the files of writers that were already finished stay behind: their commit messages
        // are dropped with the failed attempt, as without parallelism. The failing close is the
        // 5th one to end, so at most the 7 writers before it were finished (4 close threads).
        // Files of writers that were still pending must be deleted, they would be 16 or more.
        assertNoFilesLeft("failing", fileIO, 7);
    }

    @Test
    public void testCancelWhileWaitingForFreeCloseThread() throws Exception {
        // Every close hangs, like an S3 upload that never returns, and ignores interrupts.
        CountDownLatch release = new CountDownLatch(1);
        SlowCloseFileIO fileIO = new SlowCloseFileIO(0, -1, release);
        int parallelism = 2;
        FileStoreTable table = createTable("cancel", parallelism, fileIO);
        TableWriteImpl<?> write = table.newWrite(UUID.randomUUID().toString());
        writeRecords(write);

        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread caller =
                new Thread(
                        () -> {
                            try {
                                write.prepareCommit(false, 0);
                            } catch (Throwable t) {
                                failure.set(t);
                            }
                        },
                        "prepare-commit-caller");
        caller.start();
        try {
            // All close threads are stuck and the caller waits for a free one.
            waitUntil(
                    () ->
                            fileIO.blockedCloses.get() == parallelism
                                    && (caller.getState() == Thread.State.WAITING
                                            || caller.getState() == Thread.State.TIMED_WAITING));

            // Cancel the task. The caller must leave although the closes are still stuck.
            caller.interrupt();
            caller.join(30_000);

            assertThat(caller.isAlive()).isFalse();
            assertThat(failure.get()).hasStackTraceContaining("Interrupted while waiting");
        } finally {
            release.countDown();
        }
        write.close();

        // the stuck closes end later and their files are deleted by the thread that ends them
        assertNoFilesLeft("cancel", fileIO, 0);
    }

    @Test
    public void testChangelogProducerInputSameAsSequential() throws Exception {
        Consumer<Options> input =
                conf ->
                        conf.set(
                                CoreOptions.CHANGELOG_PRODUCER,
                                CoreOptions.ChangelogProducer.INPUT);

        List<String> sequential =
                writeAndDescribe(
                        createTable(
                                "changelog-sequential",
                                1,
                                new SlowCloseFileIO(0, -1),
                                true,
                                input));
        List<String> parallel =
                writeAndDescribe(
                        createTable(
                                "changelog-parallel", 4, new SlowCloseFileIO(0, -1), true, input));

        // every bucket wrote a changelog file, so the changelog writer was closed in the pool too
        assertThat(sequential).allMatch(m -> m.contains("/changelog=1/"));
        assertThat(parallel).isEqualTo(sequential);
    }

    @Test
    public void testFailedChangelogCloseFailsPrepareCommit() throws Exception {
        // The changelog file of a bucket is closed first, so the first close fails.
        SlowCloseFileIO fileIO = new SlowCloseFileIO(5, 1);
        FileStoreTable table =
                createTable(
                        "failing-changelog",
                        4,
                        fileIO,
                        true,
                        conf ->
                                conf.set(
                                        CoreOptions.CHANGELOG_PRODUCER,
                                        CoreOptions.ChangelogProducer.INPUT));
        TableWriteImpl<?> write = table.newWrite(UUID.randomUUID().toString());
        writeRecords(write);

        assertThatThrownBy(() -> write.prepareCommit(false, 0))
                .hasRootCauseMessage("injected close failure");

        write.close();

        assertNoFilesLeft("failing-changelog", fileIO, 7);
    }

    @Test
    public void testCompactionAfterParallelClose() throws Exception {
        // Compaction triggers after every flush. Compaction results are asynchronous, so compare
        // the data read back instead of the commit messages.
        Consumer<Options> compaction =
                conf -> {
                    conf.set(CoreOptions.WRITE_ONLY, false);
                    conf.set(CoreOptions.NUM_SORTED_RUNS_COMPACTION_TRIGGER, 2);
                };
        FileStoreTable table =
                createTable("compact-parallel", 4, new SlowCloseFileIO(0, -1), true, compaction);
        String user = UUID.randomUUID().toString();
        TableWriteImpl<?> write = table.newWrite(user);
        TableCommitImpl commit = table.newCommit(user);

        // 4 rounds of the same keys: every bucket gets more sorted runs than the trigger
        for (int round = 0; round < 4; round++) {
            writeRecords(write);
            commit.commit(round, write.prepareCommit(round == 3, round));
        }
        write.close();
        commit.close();

        assertThat(readAllRows(table)).containsExactlyInAnyOrderElementsOf(expectedRows());
    }

    @Test
    public void testAppendOnlyTableIgnoresTheOption() throws Exception {
        // Append-only writers do not split their commit preparation, the option must be harmless.
        List<String> messages =
                writeAndDescribe(
                        createTable(
                                "append-only", 4, new SlowCloseFileIO(0, -1), false, conf -> {}));

        assertThat(messages).hasSize(NUM_PARTITIONS * NUM_BUCKETS);
        // the writers never use the pool, so it is never created
        assertThat(countCloseThreads("append-only")).isEqualTo(0);
    }

    @Test
    public void testParallelismMustBePositive() throws Exception {
        FileStoreTable table = createTable("invalid", 1, new SlowCloseFileIO(0, -1));

        TableSchema invalid =
                table.schema()
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.WRITE_PREPARE_COMMIT_PARALLELISM.key(), "0"));

        assertThatThrownBy(() -> SchemaValidation.validateTableSchema(invalid))
                .hasMessageContaining("write-prepare-commit-parallelism should be at least 1");
    }

    @Test
    public void testPrepareCommitWithoutNewRecords() throws Exception {
        FileStoreTable table = createTable("no-new-records", 4, new SlowCloseFileIO(0, -1));
        TableWriteImpl<?> write = table.newWrite(UUID.randomUUID().toString());
        writeRecords(write);
        table.newCommit("user").commit(0, write.prepareCommit(false, 0));

        // all writers have an empty buffer now
        List<CommitMessage> second = write.prepareCommit(false, 1);

        assertThat(second).allMatch(m -> ((CommitMessageImpl) m).isEmpty());
        write.close();
    }

    @Test
    public void testClosePoolOnlyExistsWhenParallel() throws Exception {

        // the default (1) closes files one after another on the caller thread, without a pool
        SlowCloseFileIO sequentialFileIO = new SlowCloseFileIO(5, -1);
        FileStoreTable sequential = createTable("pool-sequential", 1, sequentialFileIO);
        TableWriteImpl<?> sequentialWrite = sequential.newWrite(UUID.randomUUID().toString());
        writeRecords(sequentialWrite);
        sequentialWrite.prepareCommit(false, 0);
        assertThat(countCloseThreads("pool-sequential")).isEqualTo(0);
        assertThat(sequentialFileIO.maxConcurrentCloses.get()).isEqualTo(1);
        sequentialWrite.close();

        FileStoreTable parallel = createTable("pool-parallel", 3, new SlowCloseFileIO(0, -1));
        TableWriteImpl<?> parallelWrite = parallel.newWrite(UUID.randomUUID().toString());
        writeRecords(parallelWrite);
        parallelWrite.prepareCommit(false, 0);
        assertThat(countCloseThreads("pool-parallel")).isGreaterThan(0);

        // closing the write stops the pool
        parallelWrite.close();
        waitUntil(() -> countCloseThreads("pool-parallel") == 0);
    }

    // The pool name contains the table name, so tests only see the threads of their own table.
    private static long countCloseThreads(String tableName) {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.getName().contains("paimon-prepare-commit-close-" + tableName))
                .filter(Thread::isAlive)
                .count();
    }

    private void assertNoFilesLeft(String tableName, SlowCloseFileIO fileIO, int max)
            throws Exception {
        java.nio.file.Path dir = tempDir.resolve(tableName);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (leftOver(dir, fileIO).size() > max && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(leftOver(dir, fileIO)).hasSizeLessThanOrEqualTo(max);
    }

    // files that were closed fine but nobody deleted
    private static List<String> leftOver(java.nio.file.Path dir, SlowCloseFileIO fileIO) {
        List<String> files = listDataFiles(dir);
        files.removeAll(fileIO.failedCloseFiles);
        return files;
    }

    private static List<String> listDataFiles(java.nio.file.Path dir) {
        try (java.util.stream.Stream<java.nio.file.Path> files = java.nio.file.Files.walk(dir)) {
            return files.filter(java.nio.file.Files::isRegularFile)
                    .map(f -> f.getFileName().toString())
                    .filter(f -> f.startsWith("data-") || f.startsWith("changelog-"))
                    .collect(java.util.stream.Collectors.toList());
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private static void waitUntil(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).isLessThan(deadline);
            Thread.sleep(10);
        }
    }

    private List<String> writeAndDescribe(String name, int parallelism, SlowCloseFileIO fileIO)
            throws Exception {
        return writeAndDescribe(createTable(name, parallelism, fileIO));
    }

    private List<String> writeAndDescribe(FileStoreTable table) throws Exception {
        TableWriteImpl<?> write = table.newWrite(UUID.randomUUID().toString());
        writeRecords(write);
        List<CommitMessage> messages = write.prepareCommit(false, 0);

        // messages are compared in the order they are returned
        List<String> described = new ArrayList<>();
        for (CommitMessage message : messages) {
            CommitMessageImpl impl = (CommitMessageImpl) message;
            long rows =
                    impl.newFilesIncrement().newFiles().stream().mapToLong(f -> f.rowCount()).sum();
            described.add(
                    impl.partition().getInt(0)
                            + "/"
                            + impl.bucket()
                            + "/files="
                            + impl.newFilesIncrement().newFiles().size()
                            + "/changelog="
                            + impl.newFilesIncrement().changelogFiles().size()
                            + "/rows="
                            + rows);
        }

        // the data is committed and complete
        table.newCommit("user").commit(0, messages);
        long total = 0;
        for (CommitMessage message : messages) {
            total +=
                    ((CommitMessageImpl) message)
                            .newFilesIncrement().newFiles().stream()
                                    .mapToLong(f -> f.rowCount())
                                    .sum();
        }
        assertThat(total).isEqualTo((long) NUM_PARTITIONS * NUM_KEYS);

        // No data loss: read every row back from the committed table. It must be exactly the
        // rows that were written, none missing and none twice.
        assertThat(readAllRows(table)).containsExactlyInAnyOrderElementsOf(expectedRows());

        write.close();
        return described;
    }

    private static List<String> expectedRows() {
        List<String> rows = new ArrayList<>();
        for (int pt = 0; pt < NUM_PARTITIONS; pt++) {
            for (int k = 0; k < NUM_KEYS; k++) {
                rows.add(pt + "," + k + "," + k);
            }
        }
        return rows;
    }

    private static List<String> readAllRows(FileStoreTable table) throws Exception {
        List<String> rows = new ArrayList<>();
        ReadBuilder readBuilder = table.newReadBuilder();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(
                    row -> rows.add(row.getInt(0) + "," + row.getInt(1) + "," + row.getLong(2)));
        }
        return rows;
    }

    private void writeRecords(TableWriteImpl<?> write) throws Exception {
        for (int pt = 0; pt < NUM_PARTITIONS; pt++) {
            for (int k = 0; k < NUM_KEYS; k++) {
                write.write(GenericRow.of(pt, k, (long) k));
            }
        }
    }

    private FileStoreTable createTable(String name, int parallelism, LocalFileIO fileIO)
            throws Exception {
        return createTable(name, parallelism, fileIO, true, conf -> {});
    }

    private FileStoreTable createTable(
            String name,
            int parallelism,
            LocalFileIO fileIO,
            boolean primaryKey,
            Consumer<Options> customizer)
            throws Exception {
        Path tablePath = new Path(tempDir.toString(), name);
        Options conf = new Options();
        conf.set(CoreOptions.BUCKET, NUM_BUCKETS);
        conf.set(CoreOptions.WRITE_PREPARE_COMMIT_PARALLELISM, parallelism);
        conf.set(CoreOptions.WRITE_ONLY, true);
        if (!primaryKey) {
            conf.set(CoreOptions.BUCKET_KEY, "k");
        }
        customizer.accept(conf);
        TableSchema tableSchema =
                SchemaUtils.forceCommit(
                        new FileSystemSchemaManager(LocalFileIO.create(), tablePath),
                        new Schema(
                                ROW_TYPE.getFields(),
                                Collections.singletonList("pt"),
                                primaryKey ? Arrays.asList("pt", "k") : Collections.emptyList(),
                                conf.toMap(),
                                ""));
        return FileStoreTableFactory.create(fileIO, tablePath, tableSchema);
    }

    /** A {@link LocalFileIO} whose data file output streams are slow to close. */
    private static class SlowCloseFileIO extends LocalFileIO {

        private final long closeMillis;
        private final int failOnClose;

        private final AtomicInteger closeCount = new AtomicInteger();
        private final AtomicInteger concurrentCloses = new AtomicInteger();
        private final AtomicInteger maxConcurrentCloses = new AtomicInteger();

        // While set, every close hangs until it is released and ignores interrupts.
        @Nullable private final CountDownLatch blockClose;
        private final AtomicInteger blockedCloses = new AtomicInteger();

        // Files whose own close failed or was interrupted. Nobody can delete these, because the
        // writer does not know a file whose close failed (this is also true without parallelism).
        private final Set<String> failedCloseFiles = ConcurrentHashMap.newKeySet();

        private SlowCloseFileIO(long closeMillis, int failOnClose) {
            this(closeMillis, failOnClose, null);
        }

        private SlowCloseFileIO(
                long closeMillis, int failOnClose, @Nullable CountDownLatch blockClose) {
            this.closeMillis = closeMillis;
            this.failOnClose = failOnClose;
            this.blockClose = blockClose;
        }

        private void blockUntilReleased() {
            if (blockClose == null) {
                return;
            }
            blockedCloses.incrementAndGet();
            boolean interrupted = false;
            while (true) {
                try {
                    blockClose.await();
                    break;
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        @Override
        public PositionOutputStream newOutputStream(Path path, boolean overwrite)
                throws IOException {
            PositionOutputStream delegate = super.newOutputStream(path, overwrite);
            if (!path.getName().startsWith("data-") && !path.getName().startsWith("changelog-")) {
                return delegate;
            }
            return new PositionOutputStream() {
                @Override
                public long getPos() throws IOException {
                    return delegate.getPos();
                }

                @Override
                public void write(int b) throws IOException {
                    delegate.write(b);
                }

                @Override
                public void write(byte[] b) throws IOException {
                    delegate.write(b);
                }

                @Override
                public void write(byte[] b, int off, int len) throws IOException {
                    delegate.write(b, off, len);
                }

                @Override
                public void flush() throws IOException {
                    delegate.flush();
                }

                @Override
                public void close() throws IOException {
                    int now = concurrentCloses.incrementAndGet();
                    maxConcurrentCloses.accumulateAndGet(now, Math::max);
                    try {
                        blockUntilReleased();
                        if (closeMillis > 0) {
                            Thread.sleep(closeMillis);
                        }
                        if (closeCount.incrementAndGet() == failOnClose) {
                            failedCloseFiles.add(path.getName());
                            delegate.close();
                            throw new IOException("injected close failure");
                        }
                        delegate.close();
                    } catch (InterruptedException e) {
                        failedCloseFiles.add(path.getName());
                        Thread.currentThread().interrupt();
                        throw new IOException(e);
                    } finally {
                        concurrentCloses.decrementAndGet();
                    }
                }
            };
        }
    }
}
