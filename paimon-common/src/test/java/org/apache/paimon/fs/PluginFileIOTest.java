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

import org.apache.paimon.data.BlobDescriptor;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests for {@link PluginFileIO}. */
class PluginFileIOTest {

    @Test
    void testCreateBlobPresignedUrlUsesPluginClassLoader() throws IOException {
        FileIO delegate = mock(FileIO.class);
        ClassLoader pluginClassLoader = new ClassLoader() {};
        TestPluginFileIO fileIO = new TestPluginFileIO(delegate, pluginClassLoader);
        Path tableRoot = new Path("oss://bucket/table");
        BlobDescriptor descriptor =
                new BlobDescriptor("oss://bucket/table/bucket-0/data.blob", 0, 1);
        Duration validity = Duration.ofMinutes(5);
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        when(delegate.createBlobPresignedUrl(tableRoot, descriptor, validity))
                .thenAnswer(
                        ignored -> {
                            assertThat(Thread.currentThread().getContextClassLoader())
                                    .isSameAs(pluginClassLoader);
                            return "https://example";
                        });

        assertThat(fileIO.createBlobPresignedUrl(tableRoot, descriptor, validity))
                .isEqualTo("https://example");
        assertThat(fileIO.createdFor).isEqualTo(new Path(descriptor.uri()));
        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(original);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testFileListingUsesPluginClassLoader(boolean recursive) throws IOException {
        FileIO delegate = mock(FileIO.class);
        ClassLoader pluginClassLoader = new ClassLoader() {};
        TestPluginFileIO fileIO = new TestPluginFileIO(delegate, pluginClassLoader);
        Path tableRoot = new Path("oss://bucket/table");
        @SuppressWarnings("unchecked")
        RemoteIterator<FileStatus> entries = mock(RemoteIterator.class);
        FileStatus status = mock(FileStatus.class);
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        when(delegate.listFilesIterative(tableRoot, recursive))
                .thenAnswer(
                        ignored -> {
                            assertThat(Thread.currentThread().getContextClassLoader())
                                    .isSameAs(pluginClassLoader);
                            return entries;
                        });
        IOException failure = new IOException("Failed to fetch the next page");
        when(entries.hasNext())
                .thenAnswer(
                        ignored -> {
                            assertThat(Thread.currentThread().getContextClassLoader())
                                    .isSameAs(pluginClassLoader);
                            return true;
                        })
                .thenThrow(failure);
        when(entries.next())
                .thenAnswer(
                        ignored -> {
                            assertThat(Thread.currentThread().getContextClassLoader())
                                    .isSameAs(pluginClassLoader);
                            return status;
                        })
                .thenThrow(failure);

        RemoteIterator<FileStatus> actual = fileIO.listFilesIterative(tableRoot, recursive);
        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(original);
        assertThat(actual.hasNext()).isTrue();
        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(original);
        assertThat(actual.next()).isSameAs(status);
        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(original);
        assertThatThrownBy(actual::hasNext).isSameAs(failure);
        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(original);
        assertThatThrownBy(actual::next).isSameAs(failure);
        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(original);
        verify(delegate, never()).listStatus(any());
    }

    @Test
    void testDirectoryListingUsesPluginClassLoaderBetweenPages() throws IOException {
        FileIO delegate = mock(FileIO.class);
        ClassLoader pluginClassLoader = new ClassLoader() {};
        PluginFileIO fileIO = new TestPluginFileIO(delegate, pluginClassLoader);
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        Path path = new Path("oss://bucket/dir");
        FileStatus status = mock(FileStatus.class);
        @SuppressWarnings("unchecked")
        RemoteIterator<FileStatus> entries = mock(RemoteIterator.class);
        when(delegate.listStatusIterative(path)).thenReturn(entries);
        when(entries.next())
                .thenAnswer(
                        ignored -> {
                            assertThat(Thread.currentThread().getContextClassLoader())
                                    .isSameAs(pluginClassLoader);
                            return status;
                        });
        IOException failure = new IOException("Failed to fetch the next page");
        when(entries.hasNext())
                .thenAnswer(
                        ignored -> {
                            assertThat(Thread.currentThread().getContextClassLoader())
                                    .isSameAs(pluginClassLoader);
                            throw failure;
                        });

        RemoteIterator<FileStatus> actual = fileIO.listStatusIterative(path);
        assertThat(actual.next()).isSameAs(status);
        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(original);
        assertThatThrownBy(actual::hasNext).isSameAs(failure);
        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(original);
    }

    @Test
    void testBatchDeleteUsesPluginClassLoader() {
        FileIO delegate = mock(FileIO.class);
        ClassLoader pluginClassLoader = new ClassLoader() {};
        PluginFileIO fileIO = new TestPluginFileIO(delegate, pluginClassLoader);
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        List<Path> files =
                Arrays.asList(
                        new Path("oss://bucket/table/bucket-0/data-1.parquet"),
                        new Path("oss://bucket/table/bucket-0/data-2.parquet"));
        when(delegate.supportsBatchDelete(files.get(0)))
                .thenAnswer(
                        ignored -> {
                            assertThat(Thread.currentThread().getContextClassLoader())
                                    .isSameAs(pluginClassLoader);
                            return true;
                        });
        doAnswer(
                        ignored -> {
                            assertThat(Thread.currentThread().getContextClassLoader())
                                    .isSameAs(pluginClassLoader);
                            return null;
                        })
                .when(delegate)
                .deleteFilesQuietly(files);

        assertThat(fileIO.supportsBatchDelete(files.get(0))).isTrue();
        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(original);
        fileIO.deleteFilesQuietly(files);
        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(original);
        verify(delegate).deleteFilesQuietly(files);
        verify(delegate, never()).deleteQuietly(any());
    }

    private static class TestPluginFileIO extends PluginFileIO {

        private final FileIO delegate;
        private final ClassLoader classLoader;
        private Path createdFor;

        private TestPluginFileIO(FileIO delegate, ClassLoader classLoader) {
            this.delegate = delegate;
            this.classLoader = classLoader;
        }

        @Override
        public boolean isObjectStore() {
            return true;
        }

        @Override
        protected FileIO createFileIO(Path path) {
            createdFor = path;
            return delegate;
        }

        @Override
        protected ClassLoader pluginClassLoader() {
            return classLoader;
        }
    }
}
