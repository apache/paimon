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

package org.apache.paimon.format.blob;

import org.apache.paimon.data.Blob;
import org.apache.paimon.data.BlobAccessLogger;
import org.apache.paimon.data.BlobDescriptor;
import org.apache.paimon.data.BlobRef;
import org.apache.paimon.data.BlobViewStruct;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.UriReader;

import javax.annotation.Nullable;

import java.io.IOException;

/** Common reader functionality shared by blob element formats. */
abstract class AbstractBlobElementReader implements BlobElementSerializer.Reader {

    private final UriReader uriReader;
    private final String filePath;
    private final @Nullable SeekableInputStream in;
    private final boolean blobAsDescriptor;
    @Nullable private BlobViewStruct accessLogReference;

    AbstractBlobElementReader(
            FileIO fileIO,
            Path filePath,
            @Nullable SeekableInputStream in,
            boolean blobAsDescriptor) {
        this.uriReader = UriReader.fromFile(fileIO);
        this.filePath = filePath.toString();
        this.in = in;
        this.blobAsDescriptor = blobAsDescriptor;
    }

    protected final SeekableInputStream inputStream() {
        return Preconditions.checkNotNull(in, "Input stream must be available for blob reading.");
    }

    protected final boolean blobAsDescriptor() {
        return blobAsDescriptor;
    }

    @Override
    public final void setAccessLogReference(BlobViewStruct reference) {
        this.accessLogReference = reference;
    }

    protected final Blob readBlob(long position, long length) {
        if (blobAsDescriptor) {
            return new BlobRef(
                    uriReader, new BlobDescriptor(filePath, position, length), accessLogReference);
        }
        byte[] data = readInlineBlob(position, length);
        BlobAccessLogger.logContent(accessLogReference);
        return Blob.fromData(data);
    }

    protected final byte[] readInlineBlob(long position, long length) {
        Preconditions.checkArgument(
                length <= Integer.MAX_VALUE,
                "Inline BLOB is too large to read into memory: %s bytes (max %s). "
                        + "Use 'blob-as-descriptor' = true to read it as a descriptor.",
                length,
                Integer.MAX_VALUE);
        byte[] blobData = new byte[(int) length];
        SeekableInputStream in = inputStream();
        try {
            in.seek(position);
            IOUtils.readFully(in, blobData);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        return blobData;
    }

    @Override
    public void close() {
        IOUtils.closeQuietly(in);
    }
}
