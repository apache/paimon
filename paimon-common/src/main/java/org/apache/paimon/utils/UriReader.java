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

import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.OffsetSeekableInputStream;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.rest.HttpClientUtils;

import org.apache.paimon.shade.guava30.com.google.common.io.ByteStreams;
import org.apache.paimon.shade.guava30.com.google.common.io.CountingInputStream;

import java.io.IOException;

/** An interface to read uri as a stream. */
public interface UriReader {

    SeekableInputStream newInputStream(String uri) throws IOException;

    default SeekableInputStream newInputStream(String uri, long offset, long length)
            throws IOException {
        return new OffsetSeekableInputStream(newInputStream(uri), offset, length);
    }

    static UriReader fromFile(FileIO fileIO) {
        return new FileUriReader(fileIO);
    }

    static UriReader fromHttp() {
        return new HttpUriReader();
    }

    /** A {@link UriReader} uses {@link FileIO} to read file. */
    class FileUriReader implements UriReader {

        private final FileIO fileIO;

        public FileUriReader(FileIO fileIO) {
            this.fileIO = fileIO;
        }

        @Override
        public SeekableInputStream newInputStream(String uri) throws IOException {
            return fileIO.newInputStream(new Path(uri));
        }

        public boolean exists(String uri) throws IOException {
            return fileIO.exists(new Path(uri));
        }
    }

    /** A {@link UriReader} reads http uri. */
    class HttpUriReader implements UriReader {

        @Override
        public SeekableInputStream newInputStream(String uri) throws IOException {
            return newInputStream(uri, 0, -1);
        }

        @Override
        public SeekableInputStream newInputStream(String uri, long offset, long length)
                throws IOException {
            CountingInputStream in =
                    new CountingInputStream(HttpClientUtils.getAsInputStream(uri, offset, length));
            return new SeekableInputStream() {
                @Override
                public void seek(long desired) throws IOException {
                    long current = getPos();
                    if (desired < current) {
                        throw new UnsupportedOperationException("Cannot seek backwards");
                    }
                    ByteStreams.skipFully(in, desired - current);
                }

                @Override
                public long getPos() {
                    return in.getCount();
                }

                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    return in.read(b, off, len);
                }

                @Override
                public void close() throws IOException {
                    in.close();
                }

                @Override
                public int read() throws IOException {
                    return in.read();
                }
            };
        }

        public boolean exists(String uri) throws IOException {
            return HttpClientUtils.exists(uri);
        }
    }
}
