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

package org.apache.paimon.globalindex.btree;

import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.VectoredReadable;
import org.apache.paimon.utils.IOUtils;

import java.io.IOException;

/**
 * A {@link SeekableInputStream} which opens the underlying stream on first read, so a reader whose
 * blocks are all served from cache never opens the file.
 *
 * <p>Positional reads are thread-safe. Sequential reads are not, like other input streams.
 */
class LazySeekableInputStream extends SeekableInputStream implements VectoredReadable {

    /** Opens the underlying stream. */
    interface Opener {
        SeekableInputStream open() throws IOException;
    }

    private final Opener opener;
    private volatile SeekableInputStream delegate;
    private boolean closed;

    LazySeekableInputStream(Opener opener) {
        this.opener = opener;
    }

    private SeekableInputStream delegate() throws IOException {
        SeekableInputStream in = delegate;
        if (in != null) {
            return in;
        }
        synchronized (this) {
            if (closed) {
                throw new IOException("Stream is closed.");
            }
            if (delegate == null) {
                delegate = opener.open();
            }
            return delegate;
        }
    }

    boolean isOpened() {
        return delegate != null;
    }

    @Override
    public int pread(long position, byte[] buffer, int offset, int length) throws IOException {
        SeekableInputStream in = delegate();
        if (in instanceof VectoredReadable) {
            return ((VectoredReadable) in).pread(position, buffer, offset, length);
        }
        synchronized (in) {
            in.seek(position);
            return in.read(buffer, offset, length);
        }
    }

    @Override
    public void preadFully(long position, byte[] buffer, int offset, int length)
            throws IOException {
        SeekableInputStream in = delegate();
        if (in instanceof VectoredReadable) {
            ((VectoredReadable) in).preadFully(position, buffer, offset, length);
            return;
        }
        synchronized (in) {
            in.seek(position);
            IOUtils.readFully(in, buffer, offset, length);
        }
    }

    @Override
    public void seek(long desired) throws IOException {
        delegate().seek(desired);
    }

    @Override
    public long getPos() throws IOException {
        return delegate().getPos();
    }

    @Override
    public int read() throws IOException {
        return delegate().read();
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        return delegate().read(b, off, len);
    }

    @Override
    public synchronized void close() throws IOException {
        closed = true;
        if (delegate != null) {
            delegate.close();
        }
    }
}
