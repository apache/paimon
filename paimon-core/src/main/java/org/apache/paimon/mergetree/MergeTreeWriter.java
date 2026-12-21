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

package org.apache.paimon.mergetree;

import org.apache.paimon.CoreOptions.ChangelogProducer;
import org.apache.paimon.KeyValue;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.compact.CompactDeletionFile;
import org.apache.paimon.compact.CompactManager;
import org.apache.paimon.compact.CompactResult;
import org.apache.paimon.compression.CompressOptions;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.io.KeyValueFileWriterFactory;
import org.apache.paimon.io.RollingFileWriter;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.memory.MemoryOwner;
import org.apache.paimon.memory.MemorySegmentPool;
import org.apache.paimon.mergetree.compact.MergeFunction;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CommitIncrement;
import org.apache.paimon.utils.FieldsComparator;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.RecordWriter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.stream.Collectors;

/** A {@link RecordWriter} to write records and generate {@link CompactIncrement}. */
public class MergeTreeWriter implements RecordWriter<KeyValue>, MemoryOwner {

    private static final Logger LOG = LoggerFactory.getLogger(MergeTreeWriter.class);

    private final boolean writeBufferSpillable;
    private final MemorySize maxDiskSize;
    private final int sortMaxFan;
    private final CompressOptions sortCompression;
    private final IOManager ioManager;

    private final RowType keyType;
    private final RowType valueType;
    private final CompactManager compactManager;
    private final Comparator<InternalRow> keyComparator;
    private final MergeFunction<KeyValue> mergeFunction;
    private final KeyValueFileWriterFactory writerFactory;
    private final boolean commitForceCompact;
    private final ChangelogProducer changelogProducer;
    @Nullable private final FieldsComparator userDefinedSeqComparator;

    private final LinkedHashSet<DataFileMeta> newFiles;
    private final LinkedHashSet<DataFileMeta> deletedFiles;
    private final LinkedHashSet<DataFileMeta> newFilesChangelog;
    private final LinkedHashMap<String, DataFileMeta> compactBefore;
    private final LinkedHashSet<DataFileMeta> compactAfter;
    private final LinkedHashSet<DataFileMeta> compactChangelog;
    private final List<IndexFileMeta> newIndexFiles;
    private final List<IndexFileMeta> deletedIndexFiles;
    private final List<IndexFileMeta> compactNewIndexFiles;
    private final List<IndexFileMeta> compactDeletedIndexFiles;

    @Nullable private CompactDeletionFile compactDeletionFile;

    private long newSequenceNumber;
    private WriteBuffer writeBuffer;

    public MergeTreeWriter(
            boolean writeBufferSpillable,
            MemorySize maxDiskSize,
            int sortMaxFan,
            CompressOptions sortCompression,
            IOManager ioManager,
            CompactManager compactManager,
            long maxSequenceNumber,
            Comparator<InternalRow> keyComparator,
            MergeFunction<KeyValue> mergeFunction,
            KeyValueFileWriterFactory writerFactory,
            boolean commitForceCompact,
            ChangelogProducer changelogProducer,
            @Nullable CommitIncrement increment,
            @Nullable FieldsComparator userDefinedSeqComparator) {
        this.writeBufferSpillable = writeBufferSpillable;
        this.maxDiskSize = maxDiskSize;
        this.sortMaxFan = sortMaxFan;
        this.sortCompression = sortCompression;
        this.ioManager = ioManager;
        this.keyType = writerFactory.keyType();
        this.valueType = writerFactory.valueType();
        this.compactManager = compactManager;
        this.newSequenceNumber = maxSequenceNumber + 1;
        this.keyComparator = keyComparator;
        this.mergeFunction = mergeFunction;
        this.writerFactory = writerFactory;
        this.commitForceCompact = commitForceCompact;
        this.changelogProducer = changelogProducer;
        this.userDefinedSeqComparator = userDefinedSeqComparator;

        this.newFiles = new LinkedHashSet<>();
        this.deletedFiles = new LinkedHashSet<>();
        this.newFilesChangelog = new LinkedHashSet<>();
        this.compactBefore = new LinkedHashMap<>();
        this.compactAfter = new LinkedHashSet<>();
        this.compactChangelog = new LinkedHashSet<>();
        this.newIndexFiles = new ArrayList<>();
        this.deletedIndexFiles = new ArrayList<>();
        this.compactNewIndexFiles = new ArrayList<>();
        this.compactDeletedIndexFiles = new ArrayList<>();
        if (increment != null) {
            newFiles.addAll(increment.newFilesIncrement().newFiles());
            deletedFiles.addAll(increment.newFilesIncrement().deletedFiles());
            newFilesChangelog.addAll(increment.newFilesIncrement().changelogFiles());
            // index file changes must survive the restore replay too: a payload accepted
            // during checkpoint would otherwise never reach the manifest, and replaced
            // payloads would stay as zombie entries
            newIndexFiles.addAll(increment.newFilesIncrement().newIndexFiles());
            deletedIndexFiles.addAll(increment.newFilesIncrement().deletedIndexFiles());
            increment
                    .compactIncrement()
                    .compactBefore()
                    .forEach(f -> compactBefore.put(f.fileName(), f));
            compactAfter.addAll(increment.compactIncrement().compactAfter());
            compactChangelog.addAll(increment.compactIncrement().changelogFiles());
            compactNewIndexFiles.addAll(increment.compactIncrement().newIndexFiles());
            compactDeletedIndexFiles.addAll(increment.compactIncrement().deletedIndexFiles());
            updateCompactDeletionFile(increment.compactDeletionFile());
        }
    }

    private long newSequenceNumber() {
        return newSequenceNumber++;
    }

    @VisibleForTesting
    public CompactManager compactManager() {
        return compactManager;
    }

    @Override
    public void setMemoryPool(MemorySegmentPool memoryPool) {
        this.writeBuffer =
                new SortBufferWriteBuffer(
                        keyType,
                        valueType,
                        userDefinedSeqComparator,
                        memoryPool,
                        writeBufferSpillable,
                        maxDiskSize,
                        sortMaxFan,
                        sortCompression,
                        ioManager);
    }

    @Override
    public void write(KeyValue kv) throws Exception {
        long sequenceNumber = newSequenceNumber();
        InternalRow value = writerFactory.externalizeBlob(kv.valueKind(), kv.value());
        boolean success = writeBuffer.put(sequenceNumber, kv.valueKind(), kv.key(), value);
        if (!success) {
            flushWriteBuffer(false, false);
            success = writeBuffer.put(sequenceNumber, kv.valueKind(), kv.key(), value);
            if (!success) {
                throw new RuntimeException("Mem table is too small to hold a single element.");
            }
        }
    }

    @Override
    public void compact(boolean fullCompaction) throws Exception {
        flushWriteBuffer(true, fullCompaction);
    }

    @Override
    public void addNewFiles(List<DataFileMeta> files) {
        files.forEach(compactManager::addNewFile);
    }

    @Override
    public Collection<DataFileMeta> dataFiles() {
        return compactManager.allFiles();
    }

    @Override
    public long maxSequenceNumber() {
        return newSequenceNumber - 1;
    }

    @Override
    public long memoryOccupancy() {
        return writeBuffer.memoryOccupancy();
    }

    @Override
    public void flushMemory() throws Exception {
        boolean success = writeBuffer.flushMemory();
        if (!success) {
            flushWriteBuffer(false, false);
        }
    }

    private void flushWriteBuffer(boolean waitForLatestCompaction, boolean forcedFullCompaction)
            throws Exception {
        startFlush(waitForLatestCompaction, forcedFullCompaction, null).finish();
    }

    /**
     * First half of a flush: turns the records in the write buffer into data files.
     *
     * <ol>
     *   <li><b>Encode</b>: convert the buffered records into file bytes. This is CPU work and
     *       always runs on the calling thread, because the buffer's memory cannot be shared between
     *       threads.
     *   <li><b>Close</b>: finish the file, for example wait until the upload to S3 is complete.
     *       This is mostly waiting. It runs on the calling thread, or on {@code closeExecutor} if
     *       one is given, so that the waits of many buckets can overlap.
     * </ol>
     *
     * <p>The close runs on another thread, so thread-bound state of the calling thread (such as the
     * context class loader) is not available to it, like in other Paimon thread pools.
     *
     * <p>The returned {@link PendingFlush} must be finished by the calling thread. Until then the
     * new files are not registered, so nothing is lost or committed twice.
     */
    private PendingFlush startFlush(
            boolean waitForLatestCompaction,
            boolean forcedFullCompaction,
            @Nullable Executor closeExecutor)
            throws Exception {
        RollingFileWriter<KeyValue, DataFileMeta> changelogWriter = null;
        RollingFileWriter<KeyValue, DataFileMeta> dataWriter = null;
        CompletableFuture<Void> closeFuture = null;
        if (!writeBuffer.isEmpty()) {
            if (compactManager.shouldWaitForLatestCompaction()) {
                waitForLatestCompaction = true;
            }

            changelogWriter =
                    changelogProducer == ChangelogProducer.INPUT
                            ? writerFactory.createRollingChangelogFileWriter(0)
                            : null;
            dataWriter = writerFactory.createRollingMergeTreeFileWriter(0, FileSource.APPEND);

            boolean written = false;
            try {
                writeBuffer.forEach(
                        keyComparator,
                        mergeFunction,
                        changelogWriter == null ? null : changelogWriter::write,
                        dataWriter::write);
                written = true;
            } finally {
                writeBuffer.clear();
                if (!written || closeExecutor == null) {
                    // Close on this thread. This also covers a failed encode, so the half-written
                    // file is cleaned up instead of staying open.
                    // dataWriter is a local and is reachable from nowhere else, so a failing
                    // changelogWriter.close() would strand it open with its rolled files
                    // unaborted. closeAll runs both and attaches the second failure to the first.
                    IOUtils.closeAll(changelogWriter, dataWriter);
                }
            }

            if (closeExecutor != null) {
                closeFuture = closeAsync(closeExecutor, changelogWriter, dataWriter);
            }
        }
        return new PendingFlush(
                waitForLatestCompaction,
                forcedFullCompaction,
                changelogWriter,
                dataWriter,
                closeFuture);
    }

    private static CompletableFuture<Void> closeAsync(
            Executor closeExecutor,
            @Nullable RollingFileWriter<KeyValue, DataFileMeta> changelogWriter,
            RollingFileWriter<KeyValue, DataFileMeta> dataWriter) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        Runnable closeTask =
                () -> {
                    try {
                        IOUtils.closeAll(changelogWriter, dataWriter);
                        future.complete(null);
                    } catch (Throwable t) {
                        future.completeExceptionally(t);
                    }
                };
        try {
            closeExecutor.execute(closeTask);
        } catch (RejectedExecutionException e) {
            // The pool is shut down, so no thread can take the task. Close the files on this
            // thread instead, so they are never left open and the data is written.
            closeTask.run();
        } catch (Throwable t) {
            // Any other failure, most importantly an interrupt (the task is being cancelled) while
            // waiting for a free thread. Do not wait for I/O again here. Abort the writers
            // instead, which closes them and deletes the partial files.
            // Keep the interrupt flag set: the stream close of a hanging upload must not be able to
            // block the thread that is being cancelled.
            try {
                if (changelogWriter != null) {
                    changelogWriter.abort();
                }
            } finally {
                dataWriter.abort();
            }
            throw t;
        }
        return future;
    }

    /**
     * A flush that has been started but not finished. Its files may still be closing on another
     * thread. {@link #finish()} waits for them and only then registers them with this writer.
     */
    private class PendingFlush {

        private final boolean waitForLatestCompaction;
        private final boolean forcedFullCompaction;
        @Nullable private final RollingFileWriter<KeyValue, DataFileMeta> changelogWriter;
        @Nullable private final RollingFileWriter<KeyValue, DataFileMeta> dataWriter;
        @Nullable private final CompletableFuture<Void> closeFuture;

        // true once the files are registered in newFiles, from then on close() cleans them up
        private boolean registered = false;

        private PendingFlush(
                boolean waitForLatestCompaction,
                boolean forcedFullCompaction,
                @Nullable RollingFileWriter<KeyValue, DataFileMeta> changelogWriter,
                @Nullable RollingFileWriter<KeyValue, DataFileMeta> dataWriter,
                @Nullable CompletableFuture<Void> closeFuture) {
            this.waitForLatestCompaction = waitForLatestCompaction;
            this.forcedFullCompaction = forcedFullCompaction;
            this.changelogWriter = changelogWriter;
            this.dataWriter = dataWriter;
            this.closeFuture = closeFuture;
        }

        private void finish() throws Exception {
            if (dataWriter != null) {
                if (closeFuture != null) {
                    awaitClose(closeFuture);
                }

                // From here on the files are registered one by one. Set the flag first: if
                // registering fails halfway, abort() must not delete files that are already
                // registered, close() takes care of those.
                registered = true;
                if (changelogWriter != null) {
                    newFilesChangelog.addAll(changelogWriter.result());
                }

                for (DataFileMeta fileMeta : dataWriter.result()) {
                    newFiles.add(fileMeta);
                    compactManager.addNewFile(fileMeta);
                }
            }

            trySyncLatestCompaction(waitForLatestCompaction);
            compactManager.triggerCompaction(forcedFullCompaction);
        }

        /**
         * Gives up this flush after a failure. The files are not registered, so {@link #close()}
         * does not know them. Delete them as soon as their close ends: right away if it has already
         * ended, otherwise on the thread that ends it. This never waits for a slow close.
         */
        private void abort() {
            if (registered || closeFuture == null || dataWriter == null) {
                return;
            }
            closeFuture.whenComplete(
                    (ignored, failure) -> {
                        try {
                            if (failure == null) {
                                if (changelogWriter != null) {
                                    for (DataFileMeta file : changelogWriter.result()) {
                                        writerFactory.deleteFile(file);
                                    }
                                }
                                for (DataFileMeta file : dataWriter.result()) {
                                    writerFactory.deleteFile(file);
                                }
                            } else {
                                try {
                                    if (changelogWriter != null) {
                                        changelogWriter.abort();
                                    }
                                } finally {
                                    dataWriter.abort();
                                }
                            }
                        } catch (Throwable t) {
                            LOG.warn(
                                    "Could not delete the files of an abandoned flush, they stay "
                                            + "as orphan files.",
                                    t);
                        }
                    });
        }
    }

    private static void awaitClose(CompletableFuture<Void> closeFuture) throws Exception {
        try {
            closeFuture.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw e;
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw e;
        }
    }

    @Override
    public CommitIncrement prepareCommit(boolean waitCompaction) throws Exception {
        return beginPrepareCommit(waitCompaction, null).finish();
    }

    @Override
    public PendingCommit beginPrepareCommit(
            boolean waitCompaction, @Nullable Executor closeExecutor) throws Exception {
        PendingFlush flush = startFlush(waitCompaction, false, closeExecutor);
        return new PendingCommit() {
            @Override
            public CommitIncrement finish() throws Exception {
                return finishPrepareCommit(flush, waitCompaction);
            }

            @Override
            public void abort() {
                flush.abort();
            }
        };
    }

    private CommitIncrement finishPrepareCommit(PendingFlush flush, boolean waitCompaction)
            throws Exception {
        flush.finish();
        if (commitForceCompact) {
            waitCompaction = true;
        }
        // Decide again whether to wait here.
        // For example, in the case of repeated failures in writing, it is possible that Level 0
        // files were successfully committed, but failed to restart during the compaction phase,
        // which may result in an increasing number of Level 0 files. This wait can avoid this
        // situation.
        if (compactManager.shouldWaitForPreparingCheckpoint()) {
            waitCompaction = true;
        }
        trySyncLatestCompaction(waitCompaction);
        writerFactory.prepareCommit();
        return drainIncrement();
    }

    @Override
    public boolean compactNotCompleted() {
        compactManager.triggerCompaction(false);
        return compactManager.compactNotCompleted();
    }

    @Override
    public void sync() throws Exception {
        trySyncLatestCompaction(true);
    }

    private CommitIncrement drainIncrement() {
        DataIncrement dataIncrement =
                new DataIncrement(
                        new ArrayList<>(newFiles),
                        new ArrayList<>(deletedFiles),
                        new ArrayList<>(newFilesChangelog),
                        new ArrayList<>(newIndexFiles),
                        new ArrayList<>(deletedIndexFiles));
        CompactIncrement compactIncrement =
                new CompactIncrement(
                        new ArrayList<>(compactBefore.values()),
                        new ArrayList<>(compactAfter),
                        new ArrayList<>(compactChangelog),
                        new ArrayList<>(compactNewIndexFiles),
                        new ArrayList<>(compactDeletedIndexFiles));
        CompactDeletionFile drainDeletionFile = compactDeletionFile;

        newFiles.clear();
        deletedFiles.clear();
        newFilesChangelog.clear();
        newIndexFiles.clear();
        deletedIndexFiles.clear();
        compactBefore.clear();
        compactAfter.clear();
        compactChangelog.clear();
        compactNewIndexFiles.clear();
        compactDeletedIndexFiles.clear();
        compactDeletionFile = null;

        return new CommitIncrement(dataIncrement, compactIncrement, drainDeletionFile);
    }

    private void trySyncLatestCompaction(boolean blocking) throws Exception {
        Optional<CompactResult> result = compactManager.getCompactionResult(blocking);
        result.ifPresent(this::updateCompactResult);
    }

    private void updateCompactResult(CompactResult result) {
        Set<String> afterFiles =
                result.after().stream().map(DataFileMeta::fileName).collect(Collectors.toSet());
        for (DataFileMeta file : result.before()) {
            if (compactAfter.remove(file)) {
                // This is an intermediate file (not a new data file), which is no longer needed
                // after compaction and can be deleted directly, but upgrade file is required by
                // previous snapshot and following snapshot, so we should ensure:
                // 1. This file is not the output of upgraded.
                // 2. This file is not the input of upgraded.
                if (!compactBefore.containsKey(file.fileName())
                        && !afterFiles.contains(file.fileName())) {
                    writerFactory.deleteFile(file);
                }
            } else {
                compactBefore.put(file.fileName(), file);
            }
        }
        compactAfter.addAll(result.after());
        compactChangelog.addAll(result.changelog());

        updateCompactDeletionFile(result.deletionFile());
    }

    private void updateCompactDeletionFile(@Nullable CompactDeletionFile newDeletionFile) {
        if (newDeletionFile != null) {
            compactDeletionFile =
                    compactDeletionFile == null
                            ? newDeletionFile
                            : newDeletionFile.mergeOldFile(compactDeletionFile);
        }
    }

    @Override
    public void close() throws Exception {
        if (writeBuffer != null) {
            writeBuffer.clear();
        }
        IOUtils.closeAll(
                writerFactory::abortManagedBlobWrites,
                () -> {
                    // cancel compaction so that it does not block job cancelling
                    compactManager.cancelCompaction();
                    sync();
                },
                compactManager::close,
                this::cleanTemporaryFiles);
    }

    private void cleanTemporaryFiles() throws Exception {
        // delete temporary files
        List<DataFileMeta> delete = new ArrayList<>(newFiles);
        newFiles.clear();
        deletedFiles.clear();

        for (DataFileMeta file : newFilesChangelog) {
            writerFactory.deleteFile(file);
        }
        newFilesChangelog.clear();

        for (DataFileMeta file : compactAfter) {
            // upgrade file is required by previous snapshot, so we should ensure that this file is
            // not the output of upgraded.
            if (!compactBefore.containsKey(file.fileName())) {
                delete.add(file);
            }
        }

        compactAfter.clear();

        for (DataFileMeta file : compactChangelog) {
            writerFactory.deleteFile(file);
        }
        compactChangelog.clear();

        for (DataFileMeta file : delete) {
            writerFactory.deleteFile(file);
        }

        if (compactDeletionFile != null) {
            compactDeletionFile.clean();
        }
    }
}
