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

package org.apache.paimon.operation;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValue;
import org.apache.paimon.Snapshot;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.compact.CompactDeletionFile;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BlobConsumer;
import org.apache.paimon.deletionvectors.BucketedDvMaintainer;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.index.DynamicBucketIndexMaintainer;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.pk.BucketedPrimaryKeyIndexMaintainer;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.memory.MemoryPoolFactory;
import org.apache.paimon.metrics.MetricRegistry;
import org.apache.paimon.operation.metrics.CompactionMetrics;
import org.apache.paimon.partition.PartitionTimeExtractor;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CommitIncrement;
import org.apache.paimon.utils.ExecutorThreadFactory;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.RecordWriter;
import org.apache.paimon.utils.RowDataToObjectArrayConverter;
import org.apache.paimon.utils.SnapshotManager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.paimon.CoreOptions.PARTITION_DEFAULT_NAME;
import static org.apache.paimon.io.DataFileMeta.getMaxSequenceNumber;
import static org.apache.paimon.shade.guava30.com.google.common.base.MoreObjects.firstNonNull;
import static org.apache.paimon.utils.FileStorePathFactory.getPartitionComputer;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * Base {@link FileStoreWrite} implementation.
 *
 * @param <T> type of record to write.
 */
public abstract class AbstractFileStoreWrite<T> implements FileStoreWrite<T> {

    private static final Logger LOG = LoggerFactory.getLogger(AbstractFileStoreWrite.class);

    private final int writerNumberMax;
    private final int prepareCommitParallelism;
    @Nullable private ExecutorService prepareCommitExecutor;
    @Nullable private final DynamicBucketIndexMaintainer.Factory dbMaintainerFactory;
    @Nullable private final BucketedDvMaintainer.Factory dvMaintainerFactory;

    @Nullable
    private final BucketedPrimaryKeyIndexMaintainer.Factory primaryKeyIndexMaintainerFactory;

    private final int numBuckets;
    private final RowType partitionType;

    @Nullable private final PartitionTimestampValidator partitionTimestampValidator;

    @Nullable protected IOManager ioManager;

    protected final Map<BinaryRow, Map<Integer, WriterContainer<T>>> writers;

    protected WriteRestore restore;
    private ExecutorService lazyCompactExecutor;
    private ExecutorService lazyPrimaryKeyIndexExecutor;
    private boolean closeCompactExecutorWhenLeaving = true;
    private boolean ignorePreviousFiles = false;
    private boolean ignoreNumBucketCheck = false;

    protected final SnapshotManager snapshotManager;
    protected CompactionMetrics compactionMetrics = null;
    protected final String tableName;
    protected final Identifier tableIdentifier;
    private final boolean legacyPartitionName;
    private final CoreOptions options;

    protected AbstractFileStoreWrite(
            SnapshotManager snapshotManager,
            FileStoreScan scan,
            @Nullable DynamicBucketIndexMaintainer.Factory dbMaintainerFactory,
            @Nullable BucketedDvMaintainer.Factory dvMaintainerFactory,
            @Nullable BucketedPrimaryKeyIndexMaintainer.Factory primaryKeyIndexMaintainerFactory,
            Identifier tableIdentifier,
            CoreOptions options,
            RowType partitionType) {
        IndexFileHandler indexFileHandler = null;
        if (dbMaintainerFactory != null) {
            indexFileHandler = dbMaintainerFactory.indexFileHandler();
        } else if (dvMaintainerFactory != null) {
            indexFileHandler = dvMaintainerFactory.indexFileHandler();
        } else if (primaryKeyIndexMaintainerFactory != null) {
            indexFileHandler = primaryKeyIndexMaintainerFactory.indexFileHandler();
        }
        this.snapshotManager = snapshotManager;
        this.restore = new FileSystemWriteRestore(options, snapshotManager, scan, indexFileHandler);
        this.dbMaintainerFactory = dbMaintainerFactory;
        this.dvMaintainerFactory = dvMaintainerFactory;
        this.primaryKeyIndexMaintainerFactory = primaryKeyIndexMaintainerFactory;
        this.numBuckets = options.bucket();
        this.partitionType = partitionType;
        this.writers = new HashMap<>();
        this.tableName = tableIdentifier.getObjectName();
        this.tableIdentifier = tableIdentifier;
        this.writerNumberMax = options.writeMaxWritersToSpill();
        this.prepareCommitParallelism = options.writePrepareCommitParallelism();
        this.legacyPartitionName = options.legacyPartitionName();
        this.options = options;
        this.partitionTimestampValidator =
                PartitionTimestampValidator.create(options, partitionType);
    }

    @Override
    public FileStoreWrite<T> withWriteRestore(WriteRestore writeRestore) {
        this.restore = writeRestore;
        return this;
    }

    @Override
    public FileStoreWrite<T> withIOManager(IOManager ioManager) {
        this.ioManager = ioManager;
        return this;
    }

    @Override
    public FileStoreWrite<T> withMemoryPoolFactory(MemoryPoolFactory memoryPoolFactory) {
        return this;
    }

    @Override
    public FileStoreWrite<T> withBlobConsumer(BlobConsumer blobConsumer) {
        return this;
    }

    @Override
    public void withIgnorePreviousFiles(boolean ignorePreviousFiles) {
        this.ignorePreviousFiles = ignorePreviousFiles;
    }

    @Override
    public void withIgnoreNumBucketCheck(boolean ignoreNumBucketCheck) {
        this.ignoreNumBucketCheck = ignoreNumBucketCheck;
    }

    @Override
    public void withCompactExecutor(ExecutorService compactExecutor) {
        this.lazyCompactExecutor = compactExecutor;
        this.closeCompactExecutorWhenLeaving = false;
    }

    @Override
    public void write(BinaryRow partition, int bucket, T data) throws Exception {
        WriterContainer<T> container = getWriterWrapper(partition, bucket);
        write(container, data);
    }

    @Override
    public void write(BinaryRow partition, int bucket, int totalBuckets, T data) throws Exception {
        checkArgument(totalBuckets > 0, "Total number of buckets must be positive.");
        checkArgument(
                bucket >= 0 && bucket < totalBuckets,
                "Bucket %s is out of range [0, %s).",
                bucket,
                totalBuckets);
        WriterContainer<T> container = getWriterWrapper(partition, bucket, totalBuckets);
        write(container, data);
    }

    private void write(WriterContainer<T> container, T data) throws Exception {
        container.writer.write(data);
        if (container.dynamicBucketMaintainer != null) {
            container.dynamicBucketMaintainer.notifyNewRecord((KeyValue) data);
        }
    }

    @Override
    public void compact(BinaryRow partition, int bucket, boolean fullCompaction) throws Exception {
        getWriterWrapper(partition, bucket).writer.compact(fullCompaction);
    }

    @Override
    public void notifyNewFiles(
            long snapshotId, BinaryRow partition, int bucket, List<DataFileMeta> files) {
        WriterContainer<T> writerContainer = getWriterWrapper(partition, bucket);
        if (LOG.isDebugEnabled()) {
            LOG.debug(
                    "Get extra compact files for partition {}, bucket {}. Extra snapshot {}, base snapshot {}.\nFiles: {}",
                    partition,
                    bucket,
                    snapshotId,
                    writerContainer.baseSnapshotId,
                    files);
        }
        if (snapshotId > writerContainer.baseSnapshotId) {
            writerContainer.writer.addNewFiles(files);
        }
    }

    @Override
    public List<CommitMessage> prepareCommit(boolean waitCompaction, long commitIdentifier)
            throws Exception {
        Map<WriterContainer<T>, RecordWriter.PendingCommit> pendingCommits =
                prepareCommitParallelism > 1 ? beginAllPrepareCommits(waitCompaction) : null;
        try {
            List<CommitMessage> result =
                    collectCommitMessages(waitCompaction, commitIdentifier, pendingCommits);
            // Safety net: every started writer must have been finished above. If one was missed
            // its files would be written but never committed, so fail instead of dropping them.
            if (pendingCommits != null && !pendingCommits.isEmpty()) {
                throw new IllegalStateException(
                        pendingCommits.size()
                                + " writers started preparing their commit but were never finished.");
            }
            return result;
        } catch (Throwable t) {
            if (pendingCommits != null) {
                cancelPendingCloses(pendingCommits);
            }
            throw t;
        }
    }

    private List<CommitMessage> collectCommitMessages(
            boolean waitCompaction,
            long commitIdentifier,
            @Nullable Map<WriterContainer<T>, RecordWriter.PendingCommit> pendingCommits)
            throws Exception {
        Function<WriterContainer<T>, Boolean> writerCleanChecker;
        if (writers.values().stream()
                        .map(Map::values)
                        .flatMap(Collection::stream)
                        .mapToLong(w -> w.lastModifiedCommitIdentifier)
                        .max()
                        .orElse(Long.MIN_VALUE)
                == Long.MIN_VALUE) {
            // If this is the first commit, no writer should be cleaned.
            writerCleanChecker = writerContainer -> false;
        } else {
            writerCleanChecker = createWriterCleanChecker();
        }

        List<CommitMessage> result = new ArrayList<>();
        boolean requiresCompactionBaseline = requiresCompactionBaseline();

        Iterator<Map.Entry<BinaryRow, Map<Integer, WriterContainer<T>>>> partIter =
                writers.entrySet().iterator();
        while (partIter.hasNext()) {
            Map.Entry<BinaryRow, Map<Integer, WriterContainer<T>>> partEntry = partIter.next();
            BinaryRow partition = partEntry.getKey();
            Iterator<Map.Entry<Integer, WriterContainer<T>>> bucketIter =
                    partEntry.getValue().entrySet().iterator();
            while (bucketIter.hasNext()) {
                Map.Entry<Integer, WriterContainer<T>> entry = bucketIter.next();
                int bucket = entry.getKey();
                WriterContainer<T> writerContainer = entry.getValue();

                // Keep the handle in the map until it is finished, so that a failure in finish()
                // still lets cancelPendingCloses() clean up its files.
                RecordWriter.PendingCommit pendingCommit =
                        pendingCommits == null ? null : pendingCommits.get(writerContainer);
                CommitIncrement increment =
                        pendingCommit == null
                                ? writerContainer.writer.prepareCommit(waitCompaction)
                                : pendingCommit.finish();
                if (pendingCommit != null) {
                    pendingCommits.remove(writerContainer);
                }
                DataIncrement newFilesIncrement = increment.newFilesIncrement();
                CompactIncrement compactIncrement = increment.compactIncrement();
                if (writerContainer.dynamicBucketMaintainer != null) {
                    newFilesIncrement
                            .newIndexFiles()
                            .addAll(writerContainer.dynamicBucketMaintainer.prepareCommit());
                }
                if (writerContainer.primaryKeyIndexMaintainer != null) {
                    writerContainer.primaryKeyIndexMaintainer.prepareCommit(
                            newFilesIncrement, compactIncrement, waitCompaction);
                }
                CompactDeletionFile compactDeletionFile = increment.compactDeletionFile();
                if (compactDeletionFile != null) {
                    compactDeletionFile
                            .getOrCompute()
                            .ifPresent(compactIncrement.newIndexFiles()::add);
                }
                CommitMessageImpl committable =
                        new CommitMessageImpl(
                                partition,
                                bucket,
                                writerContainer.totalBuckets,
                                newFilesIncrement,
                                compactIncrement,
                                requiresCompactionBaseline ? writerContainer.baseSnapshotId : null);
                result.add(committable);

                if (committable.isEmpty()) {
                    if (writerCleanChecker.apply(writerContainer)
                            && (writerContainer.primaryKeyIndexMaintainer == null
                                    || !writerContainer.primaryKeyIndexMaintainer
                                            .buildNotCompleted())) {
                        // Clear writer if no update, and if its latest modification has committed.
                        //
                        // We need a mechanism to clear writers, otherwise there will be more and
                        // more such as yesterday's partition that no longer needs to be written.
                        if (LOG.isDebugEnabled()) {
                            LOG.debug(
                                    "Closing writer for partition {}, bucket {}. "
                                            + "Writer's last modified identifier is {}, "
                                            + "while current commit identifier is {}.",
                                    partition,
                                    bucket,
                                    writerContainer.lastModifiedCommitIdentifier,
                                    commitIdentifier);
                        }
                        writerContainer.writer.close();
                        if (writerContainer.primaryKeyIndexMaintainer != null) {
                            writerContainer.primaryKeyIndexMaintainer.close();
                        }
                        bucketIter.remove();
                    }
                } else {
                    writerContainer.lastModifiedCommitIdentifier = commitIdentifier;
                }
            }

            if (partEntry.getValue().isEmpty()) {
                partIter.remove();
            }
        }

        return result;
    }

    // This abstract function returns a whole function (instead of just a boolean value),
    // because we do not want to introduce `commitUser` into this base class.
    //
    // For writers with no conflicts, `commitUser` might be some random value.
    protected abstract Function<WriterContainer<T>, Boolean> createWriterCleanChecker();

    protected boolean requiresCompactionBaseline() {
        return false;
    }

    protected static <T>
            Function<WriterContainer<T>, Boolean> createConflictAwareWriterCleanChecker(
                    String commitUser, WriteRestore restore) {
        long latestCommittedIdentifier = restore.latestCommittedIdentifier(commitUser);
        if (LOG.isDebugEnabled()) {
            LOG.debug("Latest committed identifier is {}", latestCommittedIdentifier);
        }

        // Condition 1: There is no more record waiting to be committed. Note that the
        // condition is < (instead of <=), because each commit identifier may have
        // multiple snapshots. We must make sure all snapshots of this identifier are
        // committed.
        //
        // Condition 2: No compaction is in progress. That is, no more changelog will be
        // produced.
        //
        // Condition 3: The writer has no postponed compaction like gentle lookup compaction.
        return writerContainer ->
                writerContainer.lastModifiedCommitIdentifier < latestCommittedIdentifier
                        && !writerContainer.writer.compactNotCompleted();
    }

    protected static <T>
            Function<WriterContainer<T>, Boolean> createNoConflictAwareWriterCleanChecker() {
        return writerContainer -> true;
    }

    /**
     * Step 1 of the parallel commit preparation: go through all writers one by one and start
     * preparing each. For every writer this encodes its buffered records (on this thread) and then
     * hands the slow part, closing the data file and waiting for the object store, to a small
     * thread pool. While that wait is running, this thread already moves on to the next writer.
     *
     * <p>The pool has {@code prepareCommitParallelism} threads and this thread blocks when all of
     * them are busy. So at most {@code prepareCommitParallelism + 1} files are open at the same
     * time, which keeps memory bounded however many buckets there are.
     *
     * <p>Nothing is committed here. Step 2 ({@link #collectCommitMessages}) waits for every writer
     * to finish and builds the commit messages.
     */
    private Map<WriterContainer<T>, RecordWriter.PendingCommit> beginAllPrepareCommits(
            boolean waitCompaction) throws Exception {
        Map<WriterContainer<T>, RecordWriter.PendingCommit> pendingCommits =
                new IdentityHashMap<>();
        Executor closeExecutor = boundedCloseExecutor();
        try {
            for (Map<Integer, WriterContainer<T>> bucketWriters : writers.values()) {
                for (WriterContainer<T> writerContainer : bucketWriters.values()) {
                    pendingCommits.put(
                            writerContainer,
                            writerContainer.writer.beginPrepareCommit(
                                    waitCompaction, closeExecutor));
                }
            }
        } catch (Throwable t) {
            cancelPendingCloses(pendingCommits);
            throw t;
        }
        return pendingCommits;
    }

    /**
     * Called after a failure or a cancel. Interrupts the file closes that are still running, so a
     * close in progress gives up, and deletes the files of every writer that was started but not
     * finished. It does not wait for slow closes, so a hanging upload cannot block the task from
     * stopping: the files of such a close are deleted by the thread that ends it.
     *
     * <p>Nothing from this attempt is committed. The checkpoint fails and the job restarts from the
     * last successful checkpoint and re-reads the input, so no records are lost. Any file that
     * could not be deleted stays behind as an unreferenced orphan file, which the {@code
     * remove_orphan_files} procedure can delete.
     */
    private void cancelPendingCloses(
            Map<WriterContainer<T>, RecordWriter.PendingCommit> pendingCommits) {
        ExecutorService pool = prepareCommitExecutor;
        // The next prepareCommit gets a fresh pool.
        prepareCommitExecutor = null;
        if (pool != null) {
            // The pool has no queue (see prepareCommitPool), so every accepted task is already
            // running. Interrupting them lets their closes give up.
            pool.shutdownNow();
        }
        for (RecordWriter.PendingCommit pendingCommit : pendingCommits.values()) {
            try {
                pendingCommit.abort();
            } catch (Throwable t) {
                LOG.warn("Could not abort a pending commit of table {}.", tableName, t);
            }
        }
        pendingCommits.clear();
    }

    /**
     * An executor with at most {@code prepareCommitParallelism} threads whose {@code execute}
     * blocks while all of them are busy. This is what limits the number of open files. The thread
     * pool is only created when the first task arrives, so tables whose writers never use it do not
     * pay for it.
     */
    private Executor boundedCloseExecutor() {
        return task -> prepareCommitPool().execute(task);
    }

    /**
     * The pool has no queue: a task is handed directly to a free thread, and when all threads are
     * busy the caller waits until one is free. So there are never tasks that have not started,
     * which a cancel would have to deal with. The wait can be interrupted, so if the task is
     * cancelled while all close threads are stuck (for example on a hanging upload), the calling
     * thread can leave instead of waiting for the uploads. Idle threads end after a short time.
     */
    private ExecutorService prepareCommitPool() {
        if (prepareCommitExecutor == null) {
            ThreadPoolExecutor pool =
                    new ThreadPoolExecutor(
                            prepareCommitParallelism,
                            prepareCommitParallelism,
                            30,
                            TimeUnit.SECONDS,
                            new SynchronousQueue<>(),
                            new ExecutorThreadFactory("paimon-prepare-commit-close-" + tableName),
                            (task, executor) -> {
                                try {
                                    while (!executor.getQueue()
                                            .offer(task, 100, TimeUnit.MILLISECONDS)) {
                                        if (executor.isShutdown()) {
                                            throw new RejectedExecutionException(
                                                    "The pool for closing data files is shut down.");
                                        }
                                    }
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    throw new IllegalStateException(
                                            "Interrupted while waiting for a free thread to "
                                                    + "close data files.",
                                            e);
                                }
                            });
            pool.allowCoreThreadTimeOut(true);
            prepareCommitExecutor = pool;
        }
        return prepareCommitExecutor;
    }

    @Override
    public void close() throws Exception {
        List<AutoCloseable> writerCloseables = new ArrayList<>();
        for (Map<Integer, WriterContainer<T>> bucketWriters : writers.values()) {
            for (WriterContainer<T> writerContainer : bucketWriters.values()) {
                writerCloseables.add(writerContainer.writer::close);
                if (writerContainer.primaryKeyIndexMaintainer != null) {
                    writerCloseables.add(writerContainer.primaryKeyIndexMaintainer::close);
                }
            }
        }

        try {
            // There is one writer per bucket per partition, each holding its own files and
            // buffers. Closing them in a plain loop meant the first failure abandoned every
            // writer behind it; closeAll runs all of them and rethrows the first failure with
            // the rest attached to it as suppressed.
            IOUtils.closeAll(writerCloseables);
        } finally {
            // These have to run whatever the writers did. Previously a single failing writer
            // also left both thread pools running for the life of the process. None of the
            // calls below throws, so the writer failure is never replaced by one of them.
            writers.clear();
            if (lazyCompactExecutor != null && closeCompactExecutorWhenLeaving) {
                lazyCompactExecutor.shutdownNow();
            }
            if (lazyPrimaryKeyIndexExecutor != null) {
                lazyPrimaryKeyIndexExecutor.shutdownNow();
            }
            if (prepareCommitExecutor != null) {
                prepareCommitExecutor.shutdownNow();
                prepareCommitExecutor = null;
            }
            if (compactionMetrics != null) {
                compactionMetrics.close();
            }
        }
    }

    @Override
    public List<State<T>> checkpoint() {
        List<State<T>> result = new ArrayList<>();

        for (Map.Entry<BinaryRow, Map<Integer, WriterContainer<T>>> partitionEntry :
                writers.entrySet()) {
            BinaryRow partition = partitionEntry.getKey();
            for (Map.Entry<Integer, WriterContainer<T>> bucketEntry :
                    partitionEntry.getValue().entrySet()) {
                int bucket = bucketEntry.getKey();
                WriterContainer<T> writerContainer = bucketEntry.getValue();

                CommitIncrement increment;
                try {
                    increment = writerContainer.writer.prepareCommit(false);
                    if (writerContainer.primaryKeyIndexMaintainer != null) {
                        writerContainer.primaryKeyIndexMaintainer.prepareCommit(
                                increment.newFilesIncrement(), increment.compactIncrement(), true);
                    }
                } catch (Exception e) {
                    throw new RuntimeException(
                            "Failed to extract state from writer of partition "
                                    + partition
                                    + " bucket "
                                    + bucket,
                            e);
                }
                // writer.allFiles() must be fetched after writer.prepareCommit(), because
                // compaction result might be updated during prepareCommit
                Collection<DataFileMeta> dataFiles = writerContainer.writer.dataFiles();
                result.add(
                        new State<>(
                                partition,
                                bucket,
                                writerContainer.totalBuckets,
                                writerContainer.baseSnapshotId,
                                writerContainer.lastModifiedCommitIdentifier,
                                dataFiles,
                                writerContainer.writer.maxSequenceNumber(),
                                writerContainer.dynamicBucketMaintainer,
                                writerContainer.deletionVectorsMaintainer,
                                writerContainer.primaryKeyIndexMaintainer,
                                increment));
            }
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("Extracted state " + result);
        }
        return result;
    }

    @Override
    public void restore(List<State<T>> states) {
        for (State<T> state : states) {
            RecordWriter<T> writer =
                    createWriter(
                            state.partition,
                            state.bucket,
                            state.dataFiles,
                            state.maxSequenceNumber,
                            state.commitIncrement,
                            compactExecutor(),
                            state.deletionVectorsMaintainer,
                            // Restore reconstructs writer state from checkpointed files, so do
                            // not ignore them.
                            false);
            notifyNewWriter(writer);
            if (state.primaryKeyIndexMaintainer != null) {
                state.primaryKeyIndexMaintainer.withExecutor(primaryKeyIndexExecutor());
            }
            WriterContainer<T> writerContainer =
                    new WriterContainer<>(
                            writer,
                            state.totalBuckets,
                            state.indexMaintainer,
                            state.deletionVectorsMaintainer,
                            state.primaryKeyIndexMaintainer,
                            state.baseSnapshotId);
            writerContainer.lastModifiedCommitIdentifier = state.lastModifiedCommitIdentifier;
            writers.computeIfAbsent(state.partition, k -> new HashMap<>())
                    .put(state.bucket, writerContainer);
        }
    }

    public Map<BinaryRow, List<Integer>> getActiveBuckets() {
        Map<BinaryRow, List<Integer>> result = new HashMap<>();
        for (Map.Entry<BinaryRow, Map<Integer, WriterContainer<T>>> partitions :
                writers.entrySet()) {
            result.put(partitions.getKey(), new ArrayList<>(partitions.getValue().keySet()));
        }
        return result;
    }

    protected WriterContainer<T> getWriterWrapper(BinaryRow partition, int bucket) {
        Map<Integer, WriterContainer<T>> buckets = getWriterContainers(partition);
        return buckets.computeIfAbsent(
                bucket, k -> createWriterContainer(partition.copy(), bucket));
    }

    private WriterContainer<T> getWriterWrapper(BinaryRow partition, int bucket, int totalBuckets) {
        Map<Integer, WriterContainer<T>> buckets = getWriterContainers(partition);
        if (!buckets.isEmpty()) {
            checkNumBuckets(
                    partition, totalBuckets, buckets.values().iterator().next().totalBuckets);
        }
        return buckets.computeIfAbsent(
                bucket, k -> createWriterContainer(partition.copy(), bucket, totalBuckets));
    }

    private Map<Integer, WriterContainer<T>> getWriterContainers(BinaryRow partition) {
        Map<Integer, WriterContainer<T>> buckets = writers.get(partition);
        if (buckets == null) {
            buckets = new HashMap<>();
            writers.put(partition.copy(), buckets);
        }
        return buckets;
    }

    public RecordWriter<T> createWriter(BinaryRow partition, int bucket) {
        return createWriterContainer(partition, bucket).writer;
    }

    public WriterContainer<T> createWriterContainer(BinaryRow partition, int bucket) {
        return createWriterContainer(partition, bucket, numBuckets, !ignoreNumBucketCheck);
    }

    private WriterContainer<T> createWriterContainer(
            BinaryRow partition, int bucket, int totalBuckets) {
        return createWriterContainer(partition, bucket, totalBuckets, true);
    }

    private WriterContainer<T> createWriterContainer(
            BinaryRow partition, int bucket, int expectedTotalBuckets, boolean validateNumBuckets) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("Creating writer for partition {}, bucket {}", partition, bucket);
        }

        if (partitionTimestampValidator != null) {
            partitionTimestampValidator.validate(partition);
        }

        if (writerNumber() >= writerNumberMax) {
            try {
                forceBufferSpill();
            } catch (Exception e) {
                throw new RuntimeException("Error happens while force buffer spill", e);
            }
        }

        Snapshot latestSnapshot = snapshotManager.latestSnapshotFromFileSystem();
        boolean actualIgnorePreviousFiles =
                ignorePreviousFilesForWriter(
                        partition, bucket, latestSnapshot, ignorePreviousFiles);
        RestoreFiles restored;
        Snapshot baseSnapshot;
        boolean restoreIndexes =
                dbMaintainerFactory != null
                        || dvMaintainerFactory != null
                        || primaryKeyIndexMaintainerFactory != null;
        if (ignorePreviousFiles || (actualIgnorePreviousFiles && !restoreIndexes)) {
            restored = RestoreFiles.empty();
            // An overwrite starts from empty files and checks commits made after writer creation.
            baseSnapshot = requiresCompactionBaseline() ? latestSnapshot : null;
        } else {
            restored =
                    scanExistingFileMetas(
                            partition,
                            bucket,
                            expectedTotalBuckets,
                            validateNumBuckets,
                            // Primary-key indexes also need the existing data files.
                            !actualIgnorePreviousFiles || primaryKeyIndexMaintainerFactory != null);
            baseSnapshot = restored.snapshot();
        }

        DynamicBucketIndexMaintainer indexMaintainer =
                dbMaintainerFactory == null
                        ? null
                        : dbMaintainerFactory.create(
                                partition, bucket, restored.dynamicBucketIndex());
        BucketedDvMaintainer dvMaintainer =
                dvMaintainerFactory == null
                        ? null
                        : dvMaintainerFactory.create(
                                partition, bucket, restored.deleteVectorsIndex());
        BucketedPrimaryKeyIndexMaintainer primaryKeyIndexMaintainer =
                primaryKeyIndexMaintainerFactory == null
                        ? null
                        : primaryKeyIndexMaintainerFactory.create(
                                partition,
                                bucket,
                                restored.dataFiles(),
                                restored.sourceIndexPayloads(),
                                primaryKeyIndexExecutor(),
                                ioManager,
                                DeletionVector.factory(dvMaintainer));

        List<DataFileMeta> restoreFiles = actualIgnorePreviousFiles ? null : restored.dataFiles();
        if (restoreFiles == null) {
            restoreFiles = new ArrayList<>();
        }
        RecordWriter<T> writer =
                createWriter(
                        partition.copy(),
                        bucket,
                        restoreFiles,
                        startingMaxSequenceNumber(
                                getMaxSequenceNumber(restoreFiles), latestSnapshot),
                        null,
                        compactExecutor(),
                        dvMaintainer,
                        actualIgnorePreviousFiles);
        notifyNewWriter(writer);

        return new WriterContainer<>(
                writer,
                firstNonNull(restored.totalBuckets(), expectedTotalBuckets),
                indexMaintainer,
                dvMaintainer,
                primaryKeyIndexMaintainer,
                baseSnapshot == null ? null : baseSnapshot.id());
    }

    private long writerNumber() {
        return writers.values().stream().mapToLong(Map::size).sum();
    }

    protected boolean ignorePreviousFilesForWriter(
            BinaryRow partition,
            int bucket,
            @Nullable Snapshot latestSnapshot,
            boolean ignorePreviousFiles) {
        return ignorePreviousFiles;
    }

    @VisibleForTesting
    long startingMaxSequenceNumber(long restoredMaxSeqNumber, @Nullable Snapshot latestSnapshot) {
        if (options.writeSequenceNumberInitMode() != CoreOptions.SequenceNumberInitMode.SNAPSHOT) {
            return restoredMaxSeqNumber;
        }

        OptionalLong snapshotMaxSeqNumber =
                SequenceSnapshotProperties.maxSequenceNumber(latestSnapshot);
        long startingMaxSeqNumber =
                Math.max(restoredMaxSeqNumber, snapshotMaxSeqNumber.orElse(-1L));
        LOG.info(
                "Start writer sequence number for table {} from restored max sequence number {}, "
                        + "snapshot max sequence number {}, selected max sequence number {}, "
                        + "snapshot id {}.",
                tableName,
                restoredMaxSeqNumber,
                snapshotMaxSeqNumber.isPresent() ? snapshotMaxSeqNumber.getAsLong() : null,
                startingMaxSeqNumber,
                latestSnapshot == null ? null : latestSnapshot.id());
        return startingMaxSeqNumber;
    }

    @Override
    public FileStoreWrite<T> withMetricRegistry(MetricRegistry metricRegistry) {
        this.compactionMetrics = new CompactionMetrics(metricRegistry, tableIdentifier);
        return this;
    }

    private RestoreFiles scanExistingFileMetas(
            BinaryRow partition,
            int bucket,
            int expectedTotalBuckets,
            boolean validateNumBuckets,
            boolean scanDataFileMetas) {
        Supplier<String> partInfo =
                () ->
                        partitionType.getFieldCount() > 0
                                ? "partition "
                                        + getPartitionComputer(
                                                        partitionType,
                                                        PARTITION_DEFAULT_NAME.defaultValue(),
                                                        legacyPartitionName)
                                                .generatePartValues(partition)
                                : "table";
        RestoreFiles restored;
        try {
            restored =
                    restore.restoreFiles(
                            partition,
                            bucket,
                            dbMaintainerFactory != null,
                            dvMaintainerFactory != null,
                            primaryKeyIndexMaintainerFactory != null,
                            scanDataFileMetas);
        } catch (RuntimeException e) {
            throw new RuntimeException(
                    String.format(
                            "Failed to restore existing files for %s, bucket %d.",
                            partInfo.get(), bucket),
                    e);
        }
        if (restored.totalBuckets() != null && validateNumBuckets) {
            checkNumBuckets(partInfo.get(), expectedTotalBuckets, restored.totalBuckets());
        }
        return restored;
    }

    private void checkNumBuckets(BinaryRow partition, int expected, int previous) {
        String partInfo =
                partitionType.getFieldCount() > 0
                        ? "partition "
                                + getPartitionComputer(
                                                partitionType,
                                                PARTITION_DEFAULT_NAME.defaultValue(),
                                                legacyPartitionName)
                                        .generatePartValues(partition)
                        : "table";
        checkNumBuckets(partInfo, expected, previous);
    }

    private void checkNumBuckets(String partInfo, int expected, int previous) {
        if (expected != previous) {
            throw new RuntimeException(
                    String.format(
                            "Try to write %s with a new bucket num %d, but the previous bucket num is %d. "
                                    + "Please switch to batch mode, and perform INSERT OVERWRITE to rescale current data layout first.",
                            partInfo, expected, previous));
        }
    }

    private ExecutorService compactExecutor() {
        if (lazyCompactExecutor == null) {
            lazyCompactExecutor =
                    Executors.newSingleThreadScheduledExecutor(
                            new ExecutorThreadFactory(
                                    Thread.currentThread().getName() + "-compaction"));
        }
        return lazyCompactExecutor;
    }

    private ExecutorService primaryKeyIndexExecutor() {
        if (lazyPrimaryKeyIndexExecutor == null) {
            lazyPrimaryKeyIndexExecutor =
                    Executors.newFixedThreadPool(
                            options.primaryKeyIndexBuildParallelism(),
                            new ExecutorThreadFactory(
                                    Thread.currentThread().getName() + "-primary-key-index"));
        }
        return lazyPrimaryKeyIndexExecutor;
    }

    @VisibleForTesting
    public ExecutorService getCompactExecutor() {
        return lazyCompactExecutor;
    }

    protected void notifyNewWriter(RecordWriter<T> writer) {}

    protected abstract RecordWriter<T> createWriter(
            BinaryRow partition,
            int bucket,
            List<DataFileMeta> restoreFiles,
            long restoredMaxSeqNumber,
            @Nullable CommitIncrement restoreIncrement,
            ExecutorService compactExecutor,
            @Nullable BucketedDvMaintainer deletionVectorsMaintainer,
            boolean ignorePreviousFiles);

    // force buffer spill to avoid out of memory in batch mode
    protected void forceBufferSpill() throws Exception {}

    /**
     * {@link RecordWriter} with the snapshot id it is created upon and the identifier of its last
     * modified commit.
     */
    @VisibleForTesting
    public static class WriterContainer<T> {
        public final RecordWriter<T> writer;
        public final int totalBuckets;
        @Nullable public final DynamicBucketIndexMaintainer dynamicBucketMaintainer;
        @Nullable public final BucketedDvMaintainer deletionVectorsMaintainer;
        @Nullable public final BucketedPrimaryKeyIndexMaintainer primaryKeyIndexMaintainer;
        protected final long baseSnapshotId;
        protected long lastModifiedCommitIdentifier;

        protected WriterContainer(
                RecordWriter<T> writer,
                int totalBuckets,
                @Nullable DynamicBucketIndexMaintainer dynamicBucketMaintainer,
                @Nullable BucketedDvMaintainer deletionVectorsMaintainer,
                @Nullable BucketedPrimaryKeyIndexMaintainer primaryKeyIndexMaintainer,
                @Nullable Long baseSnapshotId) {
            this.writer = writer;
            this.totalBuckets = totalBuckets;
            this.dynamicBucketMaintainer = dynamicBucketMaintainer;
            this.deletionVectorsMaintainer = deletionVectorsMaintainer;
            this.primaryKeyIndexMaintainer = primaryKeyIndexMaintainer;
            this.baseSnapshotId =
                    baseSnapshotId == null ? Snapshot.FIRST_SNAPSHOT_ID - 1 : baseSnapshotId;
            this.lastModifiedCommitIdentifier = Long.MIN_VALUE;
        }
    }

    @VisibleForTesting
    public Map<BinaryRow, Map<Integer, WriterContainer<T>>> writers() {
        return writers;
    }

    @VisibleForTesting
    public CompactionMetrics compactionMetrics() {
        return compactionMetrics;
    }

    private static class PartitionTimestampValidator {

        private final PartitionTimeExtractor timeExtractor;
        private final RowDataToObjectArrayConverter partitionConverter;
        private final List<String> partitionKeys;

        private PartitionTimestampValidator(
                PartitionTimeExtractor timeExtractor,
                RowDataToObjectArrayConverter partitionConverter,
                List<String> partitionKeys) {
            this.timeExtractor = timeExtractor;
            this.partitionConverter = partitionConverter;
            this.partitionKeys = partitionKeys;
        }

        @Nullable
        private static PartitionTimestampValidator create(
                CoreOptions options, RowType partitionType) {
            if (!options.partitionTimestampFormatStrict()) {
                return null;
            }
            String timeFormatter = options.partitionTimestampFormatter();
            String timePattern = options.partitionTimestampPattern();
            if ((timeFormatter != null || timePattern != null)
                    && partitionType.getFieldCount() > 0) {
                return new PartitionTimestampValidator(
                        new PartitionTimeExtractor(timePattern, timeFormatter),
                        new RowDataToObjectArrayConverter(partitionType),
                        partitionType.getFieldNames());
            }
            return null;
        }

        private void validate(BinaryRow partition) {
            Object[] array = partitionConverter.convert(partition);
            RowType partitionType = partitionConverter.rowType();
            for (int i = 0; i < array.length; i++) {
                // DATE is stored as an epoch day, same as PartitionExpireStrategy#convertPartition.
                if (array[i] != null
                        && partitionType.getTypeAt(i).getTypeRoot() == DataTypeRoot.DATE) {
                    array[i] = LocalDate.ofEpochDay((Integer) array[i]);
                }
            }
            try {
                timeExtractor.extract(partitionKeys, Arrays.asList(array));
            } catch (DateTimeParseException e) {
                String partitionInfo =
                        IntStream.range(0, partitionKeys.size())
                                .mapToObj(i -> partitionKeys.get(i) + "=" + array[i])
                                .collect(Collectors.joining(", "));
                throw new IllegalArgumentException(
                        String.format(
                                "Partition %s does not match the 'partition.timestamp-formatter' or "
                                        + "'partition.timestamp-pattern' configuration. "
                                        + "This might be caused by an incorrectly specified partition field. "
                                        + "Please check your partition configuration.",
                                partitionInfo),
                        e);
            }
        }
    }
}
