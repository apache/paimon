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

package org.apache.paimon.fs;

import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.fs.cache.CachingFileIO;
import org.apache.paimon.rest.RESTTokenFileIO;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/** Base implementation of MultiPartUploadCommitter. */
public abstract class BaseMultiPartUploadCommitter<T, C> implements TwoPhaseOutputStream.Committer {

    private static final Logger LOG = LoggerFactory.getLogger(BaseMultiPartUploadCommitter.class);

    private static final long serialVersionUID = 2L;

    private final String uploadId;
    private final String objectName;
    private final List<T> uploadedParts;
    private final long byteLength;
    private final Path targetPath;

    public BaseMultiPartUploadCommitter(
            String uploadId,
            List<T> uploadedParts,
            String objectName,
            long byteLength,
            Path targetPath) {
        this.uploadId = uploadId;
        this.objectName = objectName;
        this.uploadedParts = new ArrayList<>(uploadedParts);
        this.byteLength = byteLength;
        this.targetPath = targetPath;
    }

    protected abstract MultiPartUploadStore<T, C> multiPartUploadStore(
            FileIO fileIO, Path targetPath) throws IOException;

    @Override
    public void commit(FileIO fileIO) throws IOException {
        try {
            MultiPartUploadStore<T, C> multiPartUploadStore = multiPartUploadStore(fileIO);
            multiPartUploadStore.completeMultipartUpload(
                    objectName, uploadId, uploadedParts, byteLength);
        } catch (Exception e) {
            throw new IOException("Failed to commit multipart upload with ID: " + uploadId, e);
        }
    }

    @Override
    public void discard(FileIO fileIO) throws IOException {
        try {
            abortMultipartUpload(fileIO);
        } catch (Exception e) {
            LOG.warn("Failed to discard multipart upload with ID: {}", uploadId, e);
        }
    }

    @Override
    public void discardStaging(FileIO fileIO) throws IOException {
        try {
            // A completed or already-aborted upload has no staging left to release, so a
            // not-found upload (e.g. S3 NoSuchUpload) is nothing to discard rather than a
            // failure. Aborting never deletes a completed object, so the target stays intact.
            abortMultipartUpload(fileIO);
        } catch (FileNotFoundException e) {
            LOG.debug("Multipart upload {} already gone; nothing to discard.", uploadId);
        } catch (Exception e) {
            throw new IOException("Failed to discard multipart upload with ID: " + uploadId, e);
        }
    }

    @Override
    public Path targetPath() {
        return this.targetPath;
    }

    @VisibleForTesting
    public List<T> uploadedParts() {
        return uploadedParts;
    }

    @Override
    public void clean(FileIO fileIO) throws IOException {}

    private void abortMultipartUpload(FileIO fileIO) throws IOException {
        MultiPartUploadStore<T, C> multiPartUploadStore = multiPartUploadStore(fileIO);
        multiPartUploadStore.abortMultipartUpload(objectName, uploadId);
    }

    private MultiPartUploadStore<T, C> multiPartUploadStore(FileIO fileIO) throws IOException {
        while (fileIO instanceof CachingFileIO
                || fileIO instanceof RESTTokenFileIO
                || fileIO instanceof ResolvingFileIO) {
            if (fileIO instanceof CachingFileIO) {
                fileIO = ((CachingFileIO) fileIO).delegate();
            } else if (fileIO instanceof RESTTokenFileIO) {
                fileIO = ((RESTTokenFileIO) fileIO).fileIO();
            } else {
                // The upload was started on the FileIO this resolver resolved to, and
                // multiPartUploadStore casts to that concrete type, so resolve again here.
                fileIO = ((ResolvingFileIO) fileIO).fileIO(targetPath());
            }
        }
        return multiPartUploadStore(fileIO, targetPath());
    }
}
