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

package org.apache.paimon.lookup.sort;

import org.apache.paimon.compression.BlockCompressionFactory;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.cache.CacheManager;
import org.apache.paimon.memory.MemorySliceOutput;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.utils.BloomFilter;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.util.Comparator;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests file and cache ownership in {@link SortLookupStoreReader}. */
class SortLookupStoreCloseTest {

    private static final int BLOCK_SIZE = 10 * 256;

    @TempDir java.nio.file.Path tempPath;

    private FileIO fileIO;
    private Path file;
    private File localFile;

    @BeforeEach
    void beforeEach() throws Exception {
        this.fileIO = LocalFileIO.create();
        this.file = new Path(new Path(tempPath.toUri()), UUID.randomUUID().toString());
        this.localFile = new File(file.toUri().getPath());
        writeData(500);
    }

    @Test
    void closeReleasesInputAndKeepsCachedPages() throws Exception {
        try (CacheManager manager = new CacheManager(MemorySize.ofMebiBytes(10), 0)) {
            TrackingInputStream input = new TrackingInputStream(fileIO.newInputStream(file));
            int pages;
            try (SortLookupStoreReader reader = newReader(input, manager)) {
                lookup(reader, 0);
                pages = manager.dataCache().asMap().size();
                assertThat(pages).isGreaterThan(1);
            }
            assertThat(input.closed).isTrue();
            assertThat(manager.dataCache().asMap()).hasSize(pages);
        }
    }

    private SortLookupStoreReader newReader(SeekableInputStream input, CacheManager cacheManager) {
        return new SortLookupStoreReader(
                Comparator.comparingInt(slice -> slice.readInt(0)),
                file,
                localFile.length(),
                input,
                cacheManager);
    }

    private static void lookup(SortLookupStoreReader reader, int key) throws IOException {
        MemorySliceOutput keyOut = new MemorySliceOutput(4);
        keyOut.writeInt(key);
        reader.lookup(keyOut.toSlice().getHeapMemory());
    }

    private void writeData(int recordCount) throws Exception {
        BloomFilter.Builder bloomFilterBuilder = BloomFilter.fixedBuilder(recordCount, 0.05);
        BlockCompressionFactory compressionFactory = null;
        try (PositionOutputStream outputStream = fileIO.newOutputStream(file, true);
                SortLookupStoreWriter writer =
                        new SortLookupStoreWriter(
                                outputStream, BLOCK_SIZE, bloomFilterBuilder, compressionFactory)) {
            MemorySliceOutput keyOut = new MemorySliceOutput(4);
            MemorySliceOutput valueOut = new MemorySliceOutput(4);
            for (int i = 0; i < recordCount; i++) {
                keyOut.reset();
                valueOut.reset();
                keyOut.writeInt(i * 2);
                valueOut.writeInt(i * 2);
                writer.put(keyOut.toSlice().getHeapMemory(), valueOut.toSlice().getHeapMemory());
            }
        }
    }

    /** Records whether the file handle was actually released. */
    private static class TrackingInputStream extends SeekableInputStream {

        private final SeekableInputStream delegate;
        private boolean closed;

        TrackingInputStream(SeekableInputStream delegate) {
            this.delegate = delegate;
        }

        @Override
        public void seek(long desired) throws IOException {
            delegate.seek(desired);
        }

        @Override
        public long getPos() throws IOException {
            return delegate.getPos();
        }

        @Override
        public int read() throws IOException {
            return delegate.read();
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            return delegate.read(b, off, len);
        }

        @Override
        public void close() throws IOException {
            closed = true;
            delegate.close();
        }
    }
}
