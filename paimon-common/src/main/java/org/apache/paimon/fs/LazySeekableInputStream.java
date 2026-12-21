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

import org.apache.paimon.utils.ExceptionUtils;
import org.apache.paimon.utils.IOUtils;

import java.io.IOException;
import java.nio.channels.ClosedChannelException;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A {@link SeekableInputStream} which opens the underlying stream on first read, so a reader whose
 * blocks are all served from cache never opens the file.
 *
 * <p>Positional reads are thread-safe. Sequential reads are not, like other input streams.
 */
public class LazySeekableInputStream extends SeekableInputStream implements VectoredReadable {

    /** Opens the underlying stream. */
    public interface Opener {
        SeekableInputStream open() throws IOException;
    }

    private final Opener opener;
    private final AtomicReference<SeekableInputStream> delegate = new AtomicReference<>();
    // private, so close() never waits behind an in-flight opener.open()
    private final Object openLock = new Object();
    private volatile boolean closed;

    public LazySeekableInputStream(Opener opener) {
        this.opener = opener;
    }

    /** Opens the stream if necessary to access native capabilities such as vectored reads. */
    public SeekableInputStream delegate() throws IOException {
        SeekableInputStream in = delegate.get();
        if (in != null) {
            checkNotClosed();
            return in;
        }
        boolean opened = false;
        synchronized (openLock) {
            in = delegate.get();
            if (in == null) {
                checkNotClosed();
                try {
                    in = opener.open();
                } catch (IOException e) {
                    throw translateIfClosed(e);
                }
                delegate.set(in);
                opened = true;
            }
        }
        if (opened && closed) {
            IOUtils.closeQuietly(delegate.getAndSet(null));
        }
        checkNotClosed();
        return in;
    }

    private void checkNotClosed() throws ClosedChannelException {
        if (closed) {
            throw new ClosedChannelException();
        }
    }

    private IOException translateIfClosed(IOException e) {
        if (closed
                && !ExceptionUtils.isTimeoutException(e)
                && !ExceptionUtils.isFileNotFoundException(e)
                && !ExceptionUtils.isCancellationException(e)) {
            ClosedChannelException failure = new ClosedChannelException();
            failure.initCause(e);
            return failure;
        }
        return e;
    }

    @Override
    public int pread(long position, byte[] buffer, int offset, int length) throws IOException {
        SeekableInputStream in = delegate();
        try {
            if (in instanceof VectoredReadable) {
                return ((VectoredReadable) in).pread(position, buffer, offset, length);
            }
            synchronized (in) {
                in.seek(position);
                return in.read(buffer, offset, length);
            }
        } catch (IOException e) {
            throw translateIfClosed(e);
        }
    }

    @Override
    public void preadFully(long position, byte[] buffer, int offset, int length)
            throws IOException {
        SeekableInputStream in = delegate();
        try {
            if (in instanceof VectoredReadable) {
                ((VectoredReadable) in).preadFully(position, buffer, offset, length);
                return;
            }
            synchronized (in) {
                in.seek(position);
                IOUtils.readFully(in, buffer, offset, length);
            }
        } catch (IOException e) {
            throw translateIfClosed(e);
        }
    }

    @Override
    public void seek(long desired) throws IOException {
        try {
            delegate().seek(desired);
        } catch (IOException e) {
            throw translateIfClosed(e);
        }
    }

    @Override
    public long getPos() throws IOException {
        try {
            return delegate().getPos();
        } catch (IOException e) {
            throw translateIfClosed(e);
        }
    }

    @Override
    public int read() throws IOException {
        try {
            return delegate().read();
        } catch (IOException e) {
            throw translateIfClosed(e);
        }
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        try {
            return delegate().read(b, off, len);
        } catch (IOException e) {
            throw translateIfClosed(e);
        }
    }

    @Override
    public void close() throws IOException {
        // takes no lock, so it never waits behind an in-flight remote open
        closed = true;
        SeekableInputStream in = delegate.getAndSet(null);
        if (in != null) {
            in.close();
        }
    }
}
