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

package org.apache.paimon.utils;

import org.apache.paimon.io.DataFileMeta;

import javax.annotation.Nullable;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.Executor;

/**
 * The {@code RecordWriter} is responsible for writing data and handling in-progress files used to
 * write yet un-staged data. The incremental files ready to commit is returned to the system by the
 * {@link #prepareCommit(boolean)}.
 *
 * @param <T> type of record to write.
 */
public interface RecordWriter<T> {

    /** Add a key-value element to the writer. */
    void write(T record) throws Exception;

    /**
     * Compact files related to the writer. Note that compaction process is only submitted and may
     * not be completed when the method returns.
     *
     * @param fullCompaction whether to trigger full compaction or just normal compaction
     */
    void compact(boolean fullCompaction) throws Exception;

    /**
     * Add files to the internal {@link org.apache.paimon.compact.CompactManager}.
     *
     * @param files files to add
     */
    void addNewFiles(List<DataFileMeta> files);

    /** Get all data files maintained by this writer. */
    Collection<DataFileMeta> dataFiles();

    /** Get max sequence number of records written by this writer. */
    long maxSequenceNumber();

    /**
     * Prepare for a commit.
     *
     * @param waitCompaction if this method need to wait for current compaction to complete
     * @return Incremental files in this snapshot cycle
     */
    CommitIncrement prepareCommit(boolean waitCompaction) throws Exception;

    /**
     * Same as {@link #prepareCommit(boolean)}, but split in two parts so that many writers can wait
     * for the file system at the same time.
     *
     * <p>This method does the first part and returns a handle. The slow part (closing data files
     * and waiting for the upload) may be given to {@code closeExecutor}, so the caller can start
     * the next writer meanwhile. The caller must then call {@link PendingCommit#finish()} exactly
     * once, on the same thread. The result is the same as {@link #prepareCommit(boolean)}.
     *
     * <p>The default implementation does everything right away and ignores the executor.
     *
     * @param closeExecutor runs the slow file closing. {@code execute} may block when all its
     *     threads are busy. With {@code null} everything runs on the calling thread.
     */
    default PendingCommit beginPrepareCommit(
            boolean waitCompaction, @Nullable Executor closeExecutor) throws Exception {
        CommitIncrement increment = prepareCommit(waitCompaction);
        return () -> increment;
    }

    /** A commit preparation that was started but still has to be finished by the caller. */
    @FunctionalInterface
    interface PendingCommit {
        CommitIncrement finish() throws Exception;

        /**
         * Gives up a commit preparation that will not be finished, for example because another
         * writer failed. Deletes the files it wrote, without waiting for slow closes. Does nothing
         * by default.
         */
        default void abort() {}
    }

    /**
     * Check if a compaction is in progress, or if a compaction result remains to be fetched, or if
     * a compaction should be triggered later.
     */
    boolean compactNotCompleted();

    /**
     * Sync the writer. The structure related to file reading and writing is thread unsafe, there
     * are asynchronous threads inside the writer, which should be synced before reading data.
     */
    void sync() throws Exception;

    /** Close this writer, the call will delete newly generated but not committed files. */
    void close() throws Exception;
}
