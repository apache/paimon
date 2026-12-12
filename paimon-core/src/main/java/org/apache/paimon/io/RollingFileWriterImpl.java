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

package org.apache.paimon.io;

import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.utils.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

/**
 * Writer to roll over to a new file if the current size exceed the target file size.
 *
 * @param <T> record data type.
 * @param <R> the file metadata result.
 */
public class RollingFileWriterImpl<T, R> implements RollingFileWriter<T, R> {

    private static final Logger LOG = LoggerFactory.getLogger(RollingFileWriterImpl.class);

    private final Supplier<? extends SingleFileWriter<T, R>> writerFactory;
    private final long targetFileSize;
    private final long targetFileRowNum;
    private final List<FileWriterAbortExecutor> closedWriters;
    protected final List<R> results;

    private SingleFileWriter<T, R> currentWriter = null;
    private long recordCount = 0;
    private long currentFileRecordCount = 0;
    private boolean closed = false;
    private boolean aborted = false;
    private @Nullable Throwable failure;

    public RollingFileWriterImpl(
            Supplier<? extends SingleFileWriter<T, R>> writerFactory,
            long targetFileSize,
            long targetFileRowNum) {
        Preconditions.checkArgument(
                targetFileRowNum > 0,
                "targetFileRowNum must be positive, but is %s",
                targetFileRowNum);
        this.writerFactory = writerFactory;
        this.targetFileSize = targetFileSize;
        this.targetFileRowNum = targetFileRowNum;
        this.results = new ArrayList<>();
        this.closedWriters = new ArrayList<>();
    }

    @VisibleForTesting
    public long targetFileSize() {
        return targetFileSize;
    }

    private boolean rollingFile(boolean forceCheck) throws IOException {
        return currentFileRecordCount >= targetFileRowNum
                || currentWriter.reachTargetSize(
                        forceCheck || recordCount % CHECK_ROLLING_RECORD_CNT == 0, targetFileSize);
    }

    @Override
    public void write(T row) throws IOException {
        checkWritable();
        try {
            beforeWrite(row);
            // Open the current writer if write the first record or roll over happen before.
            if (currentWriter == null) {
                openCurrentWriter();
            }

            currentWriter.write(row);
            recordCount += 1;
            currentFileRecordCount += 1;
            afterWrite(row);

            if (rollingFile(false)) {
                onRollingCondition(row);
            }
        } catch (Throwable e) {
            handleException(e);
            throw e;
        }
    }

    @Override
    public void writeBundle(BundleRecords bundle) throws IOException {
        checkWritable();
        try {
            // Open the current writer if write the first record or roll over happen before.
            if (currentWriter == null) {
                openCurrentWriter();
            }

            long rowCount = bundle.rowCount();
            currentWriter.writeBundle(bundle);
            recordCount += rowCount;
            currentFileRecordCount += rowCount;

            if (rollingFile(true)) {
                closeCurrentWriter();
            }
        } catch (Throwable e) {
            handleException(e);
            throw e;
        }
    }

    private void openCurrentWriter() {
        currentWriter = writerFactory.get();
    }

    /** Hook for rolling policies which need to close at a record boundary before writing. */
    protected void beforeWrite(T row) throws IOException {}

    /** Hook for rolling policies which track the record most recently written. */
    protected void afterWrite(T row) {}

    /** Handles a reached size or row target. The default policy rolls immediately. */
    protected void onRollingCondition(T row) throws IOException {
        closeCurrentWriter();
    }

    /** Returns whether this rolling writer currently owns an open file writer. */
    protected boolean hasCurrentWriter() {
        return currentWriter != null;
    }

    protected void closeCurrentWriter() throws IOException {
        if (currentWriter == null) {
            return;
        }

        currentWriter.close();
        // only store abort executor in memory
        // cannot store whole writer, it includes lots of memory for example column vectors to read
        // and write
        currentWriter.abortExecutor().ifPresent(closedWriters::add);
        results.add(currentWriter.result());
        currentWriter = null;
        currentFileRecordCount = 0;
        onCurrentWriterClosed();
    }

    /** Hook for rolling policies to reset state tied to the file which was just closed. */
    protected void onCurrentWriterClosed() {}

    @Override
    public long recordCount() {
        return recordCount;
    }

    @Override
    public void abort() {
        SingleFileWriter<T, R> writer = currentWriter;
        currentWriter = null;
        aborted = true;
        results.clear();

        if (writer != null) {
            writer.abort();
        }
        // Retain executors so another abort can retry failed best-effort deletions.
        for (FileWriterAbortExecutor abortExecutor : closedWriters) {
            abortExecutor.abort();
        }
    }

    @Override
    public List<R> result() {
        checkNotFailed();
        Preconditions.checkState(!aborted, "Cannot access the results of an aborted writer.");
        Preconditions.checkState(closed, "Cannot access the results unless close all writers.");
        return results;
    }

    /** Transfers ownership of abort executors for closed files to the caller. */
    public List<FileWriterAbortExecutor> drainAbortExecutors() {
        checkNotFailed();
        Preconditions.checkState(!aborted, "Cannot drain abort executors from an aborted writer.");
        Preconditions.checkState(closed, "Cannot drain abort executors unless close all writers.");
        List<FileWriterAbortExecutor> abortExecutors = new ArrayList<>(closedWriters);
        closedWriters.clear();
        return abortExecutors;
    }

    @Override
    public void close() throws IOException {
        if (closed || aborted || failure != null) {
            return;
        }

        try {
            closeCurrentWriter();
        } catch (Throwable e) {
            handleException(e);
            throw e;
        } finally {
            closed = true;
        }
    }

    private void handleException(Throwable e) {
        failure = e;
        LOG.warn(
                "Exception occurs when writing file {}. Cleaning up.",
                currentWriter == null ? null : currentWriter.path(),
                e);
        try {
            abort();
        } catch (Throwable cleanupFailure) {
            if (cleanupFailure != e) {
                e.addSuppressed(cleanupFailure);
            }
        }
    }

    private void checkWritable() {
        checkNotFailed();
        Preconditions.checkState(
                !closed && !aborted, "Cannot write to a closed or aborted writer.");
    }

    private void checkNotFailed() {
        if (failure != null) {
            throw new IllegalStateException("Cannot reuse a failed rolling file writer.", failure);
        }
    }
}
