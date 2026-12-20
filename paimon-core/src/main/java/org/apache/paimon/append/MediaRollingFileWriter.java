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

package org.apache.paimon.append;

import org.apache.paimon.data.Blob;
import org.apache.paimon.data.BlobDescriptor;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.io.BundleRecords;
import org.apache.paimon.io.RollingFileWriterImpl;
import org.apache.paimon.io.SingleFileWriter;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Rolls media packs between payload groups unless the format reaches a hard limit.
 *
 * <p>The target size is soft: after it is reached, immediately following frames backed by the same
 * encoded payload remain in the current file. A different payload, NULL, or placeholder starts a
 * new file.
 */
class MediaRollingFileWriter<R> extends RollingFileWriterImpl<InternalRow, R> {

    private @Nullable BlobDescriptor currentPayload;
    private @Nullable BlobDescriptor nextPayload;
    private boolean pendingRoll;
    private final Function<Blob, BlobDescriptor> payloadDescriptor;

    MediaRollingFileWriter(
            Supplier<? extends SingleFileWriter<InternalRow, R>> writerFactory,
            long targetFileSize,
            Function<Blob, BlobDescriptor> payloadDescriptor) {
        super(writerFactory, targetFileSize, Long.MAX_VALUE);
        this.payloadDescriptor = payloadDescriptor;
    }

    @Override
    protected void beforeWrite(InternalRow row) throws IOException {
        nextPayload = row.isNullAt(0) ? null : payloadDescriptor.apply(row.getBlob(0));
        if (hasCurrentWriter() && pendingRoll && !Objects.equals(currentPayload, nextPayload)) {
            closeCurrentWriter();
        }
    }

    @Override
    protected void afterWrite(InternalRow row) {
        currentPayload = nextPayload;
        nextPayload = null;
    }

    @Override
    protected void onRollingCondition(SingleFileWriter<InternalRow, R> writer) throws IOException {
        // Ignore the soft size target to check whether the format itself requires a roll.
        if (writer.reachTargetSize(true, Long.MAX_VALUE)) {
            closeCurrentWriter();
        } else {
            pendingRoll = true;
        }
    }

    @Override
    protected void onCurrentWriterClosed() {
        currentPayload = null;
        pendingRoll = false;
    }

    @Override
    public void writeBundle(BundleRecords records) throws IOException {
        for (InternalRow row : records) {
            write(row);
        }
    }
}
