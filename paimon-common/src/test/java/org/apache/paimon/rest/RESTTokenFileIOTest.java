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

package org.apache.paimon.rest;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BlobDescriptor;
import org.apache.paimon.factories.FactoryException;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileIOLoader;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.RemoteIterator;
import org.apache.paimon.options.Options;
import org.apache.paimon.rest.responses.GetTableTokenResponse;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Field;
import java.net.URL;
import java.net.URLConnection;
import java.net.URLStreamHandler;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.paimon.rest.RESTCatalogOptions.DATA_TOKEN_TRANSFORMER;
import static org.apache.paimon.rest.RESTCatalogOptions.DLF_OSS_ENDPOINT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests for {@link RESTTokenFileIO}. */
class RESTTokenFileIOTest {

    @Test
    void testSetFileIOCacheMaximumSize() {
        long originalMaximumSize = RESTTokenFileIO.fileIOCacheMaximumSize();
        try {
            RESTTokenFileIO.setFileIOCacheMaximumSize(2000);
            assertThat(RESTTokenFileIO.fileIOCacheMaximumSize()).isEqualTo(2000);
            assertThatThrownBy(() -> RESTTokenFileIO.setFileIOCacheMaximumSize(0))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Maximum cache size must be positive.");
        } finally {
            RESTTokenFileIO.setFileIOCacheMaximumSize(originalMaximumSize);
        }
    }

    @Test
    void testCreateBlobPresignedUrlRequiresBoundRootAndDelegates() throws IOException {
        Path tableRoot = new Path("oss://bucket/table");
        BlobDescriptor descriptor =
                new BlobDescriptor("oss://bucket/table/bucket-0/data.blob", 0, 1);
        Duration validity = Duration.ofMinutes(5);
        FileIO delegate = mock(FileIO.class);
        when(delegate.exists(any())).thenReturn(true);
        when(delegate.createBlobPresignedUrl(tableRoot, descriptor, validity))
                .thenReturn("https://example");
        FileIOLoader loader = mock(FileIOLoader.class);
        when(loader.load(any())).thenReturn(delegate);
        when(loader.getScheme()).thenReturn("oss");
        RESTApi api = mock(RESTApi.class);
        Identifier identifier = Identifier.create("db", "table");
        when(api.loadTableToken(identifier))
                .thenReturn(new GetTableTokenResponse(Collections.emptyMap(), Long.MAX_VALUE));
        RESTTokenFileIO fileIO =
                new RESTTokenFileIO(
                        CatalogContext.create(new Options(), loader, null),
                        api,
                        identifier,
                        tableRoot);

        assertThat(fileIO.createBlobPresignedUrl(tableRoot, descriptor, validity))
                .isEqualTo("https://example");
        verify(delegate).createBlobPresignedUrl(tableRoot, descriptor, validity);

        assertThatThrownBy(
                        () ->
                                fileIO.createBlobPresignedUrl(
                                        new Path("oss://bucket/other"), descriptor, validity))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("bound table root");
    }

    @Test
    void testPresigningRefreshesForRequestedLifetime() throws IOException {
        checkPresignedLifetime(
                Duration.ofHours(3), Duration.ofHours(2), Duration.ofHours(4), true, false);
    }

    @Test
    void testPresigningReusesSufficientLifetime() throws IOException {
        checkPresignedLifetime(
                Duration.ofMinutes(30), Duration.ofHours(2), Duration.ofHours(4), false, false);
    }

    @Test
    void testPresigningAcceptsWhenOneSecondExceedsValidity() throws IOException {
        checkPresignedLifetime(
                Duration.ofMinutes(90),
                Duration.ofMinutes(90).plusSeconds(1),
                Duration.ofHours(3),
                false,
                false);
    }

    @Test
    void testPresigningRejectsInsufficientRefreshedLifetime() throws IOException {
        checkPresignedLifetime(
                Duration.ofHours(3), Duration.ofHours(2), Duration.ofHours(2), true, true);
    }

    private void checkPresignedLifetime(
            Duration validity,
            Duration initialLifetime,
            Duration refreshedLifetime,
            boolean refresh,
            boolean rejected)
            throws IOException {
        Path root = new Path("oss://bucket/table");
        BlobDescriptor descriptor = new BlobDescriptor("oss://bucket/table/data.blob", 0, 1);
        FileIO delegate = mock(FileIO.class);
        when(delegate.exists(any())).thenReturn(true);
        when(delegate.createBlobPresignedUrl(root, descriptor, validity))
                .thenReturn("https://signed");
        FileIOLoader loader = mock(FileIOLoader.class);
        when(loader.load(any())).thenReturn(delegate);
        when(loader.getScheme()).thenReturn("oss");
        RESTApi api = mock(RESTApi.class);
        Identifier identifier = Identifier.create("db", "table");
        long now = System.currentTimeMillis();
        when(api.loadTableToken(identifier))
                .thenReturn(
                        new GetTableTokenResponse(
                                Collections.singletonMap(
                                        "test.token", UUID.randomUUID().toString()),
                                now + initialLifetime.toMillis()),
                        new GetTableTokenResponse(
                                Collections.singletonMap(
                                        "test.token", UUID.randomUUID().toString()),
                                now + refreshedLifetime.toMillis()));
        RESTTokenFileIO fileIO =
                new RESTTokenFileIO(
                        CatalogContext.create(new Options(), loader, null), api, identifier, root) {
                    @Override
                    long currentTimeMillis() {
                        return now;
                    }
                };
        fileIO.validToken();
        if (rejected) {
            assertThatThrownBy(() -> fileIO.createBlobPresignedUrl(root, descriptor, validity))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("credential lifetime after refresh");
            verify(delegate, never()).createBlobPresignedUrl(any(), any(), any());
        } else {
            assertThat(fileIO.createBlobPresignedUrl(root, descriptor, validity))
                    .isEqualTo("https://signed");
            verify(delegate).createBlobPresignedUrl(root, descriptor, validity);
        }
        verify(api, times(refresh ? 2 : 1)).loadTableToken(identifier);
    }

    @Test
    void testPresigningRefreshesAndResignsAfterMaterialization() throws IOException {
        Path root = new Path("oss://bucket/table");
        BlobDescriptor descriptor = new BlobDescriptor("oss://bucket/table/data.blob", 0, 1);
        Duration validity = Duration.ofMinutes(30);
        AtomicLong now = new AtomicLong(1700000000000L);
        FileIO delegate = mock(FileIO.class);
        when(delegate.exists(any())).thenReturn(true);
        when(delegate.createBlobPresignedUrl(root, descriptor, validity))
                .thenAnswer(
                        ignored -> {
                            if (now.get() == 1700000000000L) {
                                now.addAndGet(Duration.ofHours(2).toMillis());
                                return "https://first";
                            }
                            return "https://refreshed";
                        });
        FileIOLoader loader = mock(FileIOLoader.class);
        when(loader.load(any())).thenReturn(delegate);
        when(loader.getScheme()).thenReturn("oss");
        RESTApi api = mock(RESTApi.class);
        Identifier identifier = Identifier.create("db", "table");
        when(api.loadTableToken(identifier))
                .thenReturn(
                        new GetTableTokenResponse(
                                Collections.singletonMap(
                                        "test.token", UUID.randomUUID().toString()),
                                now.get() + Duration.ofHours(2).toMillis()),
                        new GetTableTokenResponse(
                                Collections.singletonMap(
                                        "test.token", UUID.randomUUID().toString()),
                                now.get() + Duration.ofHours(4).toMillis()));
        RESTTokenFileIO fileIO =
                new RESTTokenFileIO(
                        CatalogContext.create(new Options(), loader, null), api, identifier, root) {
                    @Override
                    long currentTimeMillis() {
                        return now.get();
                    }
                };

        fileIO.validToken();
        assertThat(fileIO.createBlobPresignedUrl(root, descriptor, validity))
                .isEqualTo("https://refreshed");
        verify(delegate, times(2)).createBlobPresignedUrl(root, descriptor, validity);
        verify(api, times(2)).loadTableToken(identifier);
    }

    @Test
    void testFileIOCreationFailureSurfacesAsCheckedIOException() throws IOException {
        Path tableRoot = new Path("resttoken-broken://bucket/table");
        // the loader's access check fails, so FileIO.get cannot produce an inner FileIO
        FileIO delegate = mock(FileIO.class);
        when(delegate.exists(any())).thenThrow(new IOException("token fs unavailable"));
        FileIOLoader loader = mock(FileIOLoader.class);
        when(loader.getScheme()).thenReturn("resttoken-broken");
        when(loader.load(any())).thenReturn(delegate);
        RESTApi api = mock(RESTApi.class);
        Identifier identifier = Identifier.create("db", "table");
        // a unique token, so the static token-keyed FileIO cache cannot serve another test's
        // delegate and the creation path actually runs
        when(api.loadTableToken(identifier))
                .thenReturn(
                        new GetTableTokenResponse(
                                Collections.singletonMap("token", UUID.randomUUID().toString()),
                                Long.MAX_VALUE));
        RESTTokenFileIO fileIO =
                new RESTTokenFileIO(
                        CatalogContext.create(new Options(), loader, null),
                        api,
                        identifier,
                        tableRoot);

        // FileIO operations declare IOException; failing to create the inner FileIO must
        // surface the same way instead of bypassing callers as UncheckedIOException
        assertThatThrownBy(() -> fileIO.exists(tableRoot)).isInstanceOf(IOException.class);
    }

    @Test
    void testAtomicWritesReachInnerOverrides() throws IOException {
        Path tableRoot = new Path("oss://bucket/table");
        FileIO delegate = mock(FileIO.class);
        FileIOLoader loader = mock(FileIOLoader.class);
        when(loader.load(any())).thenReturn(delegate);
        when(loader.getScheme()).thenReturn("oss");
        RESTApi api = mock(RESTApi.class);
        Identifier identifier = Identifier.create("db", "table");
        // a unique token, so the static token-keyed FileIO cache cannot serve another test's
        // delegate
        when(api.loadTableToken(identifier))
                .thenReturn(
                        new GetTableTokenResponse(
                                Collections.singletonMap("token", UUID.randomUUID().toString()),
                                Long.MAX_VALUE));
        RESTTokenFileIO fileIO =
                new RESTTokenFileIO(
                        CatalogContext.create(new Options(), loader, null),
                        api,
                        identifier,
                        tableRoot);

        Path target = new Path("oss://bucket/table/snapshot/LATEST");
        when(delegate.tryToWriteAtomic(target, "content")).thenReturn(true);

        assertThat(fileIO.tryToWriteAtomic(target, "content")).isTrue();
        verify(delegate).tryToWriteAtomic(target, "content");
        // the interface default would have written a temp file and renamed it instead
        verify(delegate, never()).rename(any(), any());

        fileIO.overwriteFileUtf8(target, "content");
        fileIO.overwriteHintFile(target, "42");
        verify(delegate).overwriteFileUtf8(target, "content");
        verify(delegate).overwriteHintFile(target, "42");
    }

    @Test
    void testIterativeListingsReachInnerOverride() throws IOException {
        Path tableRoot = new Path("oss://bucket/table");
        FileIO delegate = mock(FileIO.class);
        FileIOLoader loader = mock(FileIOLoader.class);
        when(loader.load(any())).thenReturn(delegate);
        when(loader.getScheme()).thenReturn("oss");
        RESTApi api = mock(RESTApi.class);
        Identifier identifier = Identifier.create("db", "table");
        // a unique token, so the static token-keyed FileIO cache cannot serve another test's
        // delegate
        when(api.loadTableToken(identifier))
                .thenReturn(
                        new GetTableTokenResponse(
                                Collections.singletonMap("token", UUID.randomUUID().toString()),
                                Long.MAX_VALUE));
        RESTTokenFileIO fileIO =
                new RESTTokenFileIO(
                        CatalogContext.create(new Options(), loader, null),
                        api,
                        identifier,
                        tableRoot);
        FileStatus status = mock(FileStatus.class);
        RemoteIterator<FileStatus> iterator =
                new RemoteIterator<FileStatus>() {
                    private boolean emitted;

                    @Override
                    public boolean hasNext() {
                        return !emitted;
                    }

                    @Override
                    public FileStatus next() {
                        emitted = true;
                        return status;
                    }
                };
        when(delegate.listFilesIterative(tableRoot, false)).thenReturn(iterator);

        RemoteIterator<FileStatus> actual = fileIO.listFilesIterative(tableRoot, false);

        assertThat(actual.hasNext()).isTrue();
        assertThat(actual.next()).isSameAs(status);
        assertThat(actual.hasNext()).isFalse();
        verify(delegate).listFilesIterative(tableRoot, false);
        when(delegate.listStatusIterative(tableRoot)).thenReturn(iterator);
        assertThat(fileIO.listStatusIterative(tableRoot)).isSameAs(iterator);
        // the interface default would construct its own iterator backed by listStatus
        verify(delegate, never()).listStatus(any());
    }

    @Test
    void testTokenTransformerRunsAfterCatalogOverridesAndPropagatesToInnerFileIO()
            throws IOException {
        TestRESTTokenTransformerFactories.resetCounters();
        Path tableRoot = new Path("oss://bucket/db/table");
        FileIO delegate = mock(FileIO.class);
        FileIOLoader loader = mock(FileIOLoader.class);
        when(loader.load(any())).thenReturn(delegate);
        when(loader.getScheme()).thenReturn("oss");

        Identifier systemTableId = new Identifier("db", "table", "main", "snapshots");
        Identifier baseTableId = new Identifier("db", "table", "main");
        Map<String, String> serverToken = new HashMap<>();
        serverToken.put("fs.oss.endpoint", "oss-cn-beijing-internal.aliyuncs.com");
        serverToken.put("test.unique", UUID.randomUUID().toString());
        long expiry = System.currentTimeMillis() + Duration.ofHours(6).toMillis();

        RESTApi api = mock(RESTApi.class);
        when(api.loadTableToken(baseTableId))
                .thenReturn(new GetTableTokenResponse(serverToken, expiry));

        Options options = new Options();
        options.set(DLF_OSS_ENDPOINT, "oss-cn-hangzhou-internal.aliyuncs.com");
        options.set(DATA_TOKEN_TRANSFORMER, "test-proxy,test-tag");
        options.set("test.proxy.services", "10.0.0.1:80,10.0.0.2:80");

        RESTTokenFileIO fileIO =
                new RESTTokenFileIO(
                        CatalogContext.create(options, loader, null),
                        api,
                        systemTableId,
                        tableRoot);

        RESTToken valid = fileIO.validToken();
        assertThat(TestRESTTokenTransformerFactories.LAST_IDENTIFIER.get()).isEqualTo(baseTableId);
        assertThat(TestRESTTokenTransformerFactories.LAST_PATH.get()).isEqualTo(tableRoot);
        assertThat(valid.expireAtMillis()).isEqualTo(expiry);
        assertThat(valid.token())
                .containsEntry("fs.oss.endpoint", "oss-cn-hangzhou-internal.aliyuncs.com")
                .containsEntry("fs.oss.proxy.source", "oss-cn-hangzhou-internal.aliyuncs.com")
                .containsEntry("fs.oss.proxy.services", "10.0.0.1:80,10.0.0.2:80")
                .containsEntry("fs.oss.https.enable", "false")
                .containsEntry("fs.oss.second.level.domain.enable", "false")
                .containsEntry("test.tag", "db.table@oss-cn-hangzhou-internal.aliyuncs.com");
        assertThatThrownBy(() -> valid.token().put("mutate", "nope"))
                .isInstanceOf(UnsupportedOperationException.class);
        // test-proxy returned a view over a mutable map whose entries accept setValue; the next
        // transformer must still get an immutable copy.
        Map<String, String> intermediate = TestRESTTokenTransformerFactories.LAST_TAG_INPUT.get();
        assertThat(intermediate).containsEntry("fs.oss.proxy.services", "10.0.0.1:80,10.0.0.2:80");
        Map.Entry<String, String> entry = intermediate.entrySet().iterator().next();
        assertThatThrownBy(() -> entry.setValue("mutated"))
                .isInstanceOf(UnsupportedOperationException.class);

        fileIO.fileIO();
        ArgumentCaptor<CatalogContext> contextCaptor =
                ArgumentCaptor.forClass(CatalogContext.class);
        verify(delegate, atLeastOnce()).configure(contextCaptor.capture());
        assertThat(contextCaptor.getValue().options().toMap())
                .containsEntry("fs.oss.proxy.source", "oss-cn-hangzhou-internal.aliyuncs.com")
                .containsEntry("fs.oss.proxy.services", "10.0.0.1:80,10.0.0.2:80")
                .containsEntry("fs.oss.https.enable", "false")
                .containsEntry("fs.oss.second.level.domain.enable", "false");
    }

    @Test
    void testTransformedTokenSurvivesSerializationAndLazilyRestoresTransformerOnWorkerRefresh()
            throws Exception {
        TestRESTTokenTransformerFactories.resetCounters();
        Path tableRoot = new Path("oss://bucket/db/table");
        Identifier identifier = Identifier.create("db", "table");
        long initialExpiry = System.currentTimeMillis() + Duration.ofHours(6).toMillis();
        Map<String, String> initialServerToken = new HashMap<>();
        initialServerToken.put("fs.oss.endpoint", "oss-cn-hangzhou-internal.aliyuncs.com");
        initialServerToken.put("test.unique", UUID.randomUUID().toString());

        RESTApi driverApi = mock(RESTApi.class);
        when(driverApi.loadTableToken(identifier))
                .thenReturn(new GetTableTokenResponse(initialServerToken, initialExpiry));

        Options options = new Options();
        options.set(DATA_TOKEN_TRANSFORMER, "test-proxy,test-counting");
        options.set("test.proxy.services", "10.1.0.1:80");

        RESTTokenFileIO driverFileIO =
                new RESTTokenFileIO(
                        CatalogContext.create(options), driverApi, identifier, tableRoot);
        RESTToken driverToken = driverFileIO.validToken();
        assertThat(TestRESTTokenTransformerFactories.CREATE_CALLS.get()).isEqualTo(1);
        assertThat(TestRESTTokenTransformerFactories.TRANSFORM_CALLS.get()).isEqualTo(1);
        assertThat(driverToken.token())
                .containsEntry("fs.oss.proxy.services", "10.1.0.1:80")
                .containsEntry("test.transform.count", "1");

        // Serialize on driver and deserialize on worker.
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(driverFileIO);
        }
        RESTTokenFileIO workerFileIO;
        try (ObjectInputStream ois =
                new ObjectInputStream(new ByteArrayInputStream(bos.toByteArray()))) {
            workerFileIO = (RESTTokenFileIO) ois.readObject();
        }

        // Worker reuses serialized transformed token without re-creating or calling transformers.
        RESTToken workerToken = workerFileIO.validToken();
        assertThat(workerToken).isEqualTo(driverToken);
        assertThat(TestRESTTokenTransformerFactories.CREATE_CALLS.get()).isEqualTo(1);
        assertThat(TestRESTTokenTransformerFactories.TRANSFORM_CALLS.get()).isEqualTo(1);

        // When the serialized token later expires on worker, transformers are lazily restored.
        long refreshedExpiry = System.currentTimeMillis() + Duration.ofHours(8).toMillis();
        Map<String, String> refreshedServerToken = new HashMap<>();
        refreshedServerToken.put("fs.oss.endpoint", "oss-cn-hangzhou-internal.aliyuncs.com");
        refreshedServerToken.put("test.unique", UUID.randomUUID().toString());
        RESTApi workerApi = mock(RESTApi.class);
        when(workerApi.loadTableToken(identifier))
                .thenReturn(new GetTableTokenResponse(refreshedServerToken, refreshedExpiry));

        Field apiField = RESTTokenFileIO.class.getDeclaredField("apiInstance");
        apiField.setAccessible(true);
        apiField.set(workerFileIO, workerApi);
        // Drop the worker's token, as if it had expired.
        Field tokenField = RESTTokenFileIO.class.getDeclaredField("token");
        tokenField.setAccessible(true);
        tokenField.set(workerFileIO, null);

        RESTToken refreshed = workerFileIO.validToken();
        assertThat(TestRESTTokenTransformerFactories.CREATE_CALLS.get()).isEqualTo(2);
        assertThat(TestRESTTokenTransformerFactories.TRANSFORM_CALLS.get()).isEqualTo(2);
        assertThat(refreshed.expireAtMillis()).isEqualTo(refreshedExpiry);
        assertThat(refreshed.token())
                .containsEntry("fs.oss.proxy.services", "10.1.0.1:80")
                .containsEntry("test.transform.count", "2");
    }

    @Test
    void testTokenTransformerValidationAndFailureDoNotCachePartialToken() {
        Path tableRoot = new Path("oss://bucket/db/table");
        Identifier identifier = Identifier.create("db", "table");
        RESTApi api = mock(RESTApi.class);
        when(api.loadTableToken(identifier))
                .thenReturn(
                        new GetTableTokenResponse(
                                Collections.singletonMap("k", "v"), Long.MAX_VALUE));

        Options unknown = new Options();
        unknown.set(DATA_TOKEN_TRANSFORMER, "unknown-transformer");
        assertThatThrownBy(
                        () ->
                                new RESTTokenFileIO(
                                        CatalogContext.create(unknown), api, identifier, tableRoot))
                .isInstanceOf(FactoryException.class)
                .hasMessageContaining("unknown-transformer");

        Options nullToken = new Options();
        nullToken.set(DATA_TOKEN_TRANSFORMER, "test-null-token");
        RESTTokenFileIO nullTokenFileIO =
                new RESTTokenFileIO(CatalogContext.create(nullToken), api, identifier, tableRoot);
        assertThatThrownBy(nullTokenFileIO::validToken)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("null token");

        Options nullValue = new Options();
        nullValue.set(DATA_TOKEN_TRANSFORMER, "test-null-value");
        RESTTokenFileIO nullValueFileIO =
                new RESTTokenFileIO(CatalogContext.create(nullValue), api, identifier, tableRoot);
        assertThatThrownBy(nullValueFileIO::validToken)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("null key or value for key 'fs.oss.accessKeySecret'");

        Options failing = new Options();
        failing.set(DATA_TOKEN_TRANSFORMER, "test-failing");
        failing.set("test.fail.always", "true");
        RESTTokenFileIO failingFileIO =
                new RESTTokenFileIO(CatalogContext.create(failing), api, identifier, tableRoot);
        assertThatThrownBy(failingFileIO::validToken)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("proxy discovery unavailable");
        // Failed transform must not cache an untransformed token, so a second call retries.
        assertThatThrownBy(failingFileIO::validToken)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("proxy discovery unavailable");
        verify(api, times(4)).loadTableToken(identifier);
    }

    @Test
    void testFileIOCacheIsScopedToCatalogContext() throws Exception {
        long expiry = System.currentTimeMillis() + Duration.ofHours(6).toMillis();
        String accessKey = UUID.randomUUID().toString();
        String table = "oss://bucket/db/table";
        Options options = new Options();
        options.set(DATA_TOKEN_TRANSFORMER, "test-constant");
        options.set("test.constant.value", UUID.randomUUID().toString());
        // Identical options, but each context has its own loader.
        CatalogContext context = CatalogContext.create(options, new TestFileIOLoader(), null);
        CatalogContext otherContext = CatalogContext.create(options, new TestFileIOLoader(), null);

        RESTTokenFileIO first = tokenFileIO(context, table, accessKey, expiry);
        RESTTokenFileIO otherLoader = tokenFileIO(otherContext, table, accessKey, expiry);
        assertThat(otherLoader.validToken()).isEqualTo(first.validToken());
        assertThat(otherLoader.fileIO()).isNotSameAs(first.fileIO());

        // Within one context the same table shares the FileIO created from the same options,
        // loaders and token, even when distinct server tokens transform to the same token.
        assertThat(tokenFileIO(context, table, accessKey, expiry).fileIO())
                .isSameAs(first.fileIO());
        assertThat(tokenFileIO(context, table, UUID.randomUUID().toString(), expiry).fileIO())
                .isSameAs(first.fileIO());
        // Deserialized copies keep the scope of the context that created them.
        assertThat(roundTrip(first).fileIO()).isSameAs(first.fileIO());

        // FileIO.get chooses the loader by checking access to the table path, so another table
        // gets its own FileIO, even in the same bucket with an equal transformed token.
        RESTTokenFileIO otherTable =
                tokenFileIO(
                        context,
                        "oss://bucket/db/other_table",
                        UUID.randomUUID().toString(),
                        expiry);
        assertThat(otherTable.validToken()).isEqualTo(first.validToken());
        assertThat(otherTable.fileIO()).isNotSameAs(first.fileIO());
        assertThat(tokenFileIO(context, "oss://other-bucket/db/table", accessKey, expiry).fileIO())
                .isNotSameAs(first.fileIO());
    }

    private static RESTTokenFileIO tokenFileIO(
            CatalogContext context, String tablePath, String accessKey, long expiry) {
        Identifier identifier = Identifier.create("db", "table");
        RESTApi api = mock(RESTApi.class);
        when(api.loadTableToken(identifier))
                .thenReturn(
                        new GetTableTokenResponse(
                                Collections.singletonMap("fs.oss.accessKeyId", accessKey), expiry));
        return new RESTTokenFileIO(context, api, identifier, new Path(tablePath));
    }

    private static RESTTokenFileIO roundTrip(RESTTokenFileIO fileIO) throws Exception {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(fileIO);
        }
        try (ObjectInputStream ois =
                new ObjectInputStream(new ByteArrayInputStream(bos.toByteArray()))) {
            return (RESTTokenFileIO) ois.readObject();
        }
    }

    /** Serializable loader creating a new mock {@link FileIO} for every load. */
    private static class TestFileIOLoader implements FileIOLoader {

        private static final long serialVersionUID = 1L;

        @Override
        public String getScheme() {
            return "oss";
        }

        @Override
        public FileIO load(Path path) {
            return mock(FileIO.class);
        }
    }

    @Test
    void testFailureInMiddleOfChainDoesNotCacheToken() {
        TestRESTTokenTransformerFactories.resetCounters();
        Path tableRoot = new Path("oss://bucket/db/table");
        Identifier identifier = Identifier.create("db", "table");
        RESTApi api = mock(RESTApi.class);
        when(api.loadTableToken(identifier))
                .thenReturn(
                        new GetTableTokenResponse(
                                Collections.singletonMap("k", "v"), Long.MAX_VALUE));

        Options options = new Options();
        options.set(DATA_TOKEN_TRANSFORMER, "test-counting,test-failing,test-tag");
        options.set("test.fail.always", "true");
        RESTTokenFileIO fileIO =
                new RESTTokenFileIO(CatalogContext.create(options), api, identifier, tableRoot);

        assertThatThrownBy(fileIO::validToken)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("proxy discovery unavailable");
        assertThatThrownBy(fileIO::validToken)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("proxy discovery unavailable");
        // The transformer before the failing one ran each time, and nothing was cached.
        assertThat(TestRESTTokenTransformerFactories.TRANSFORM_CALLS.get()).isEqualTo(2);
        verify(api, times(2)).loadTableToken(identifier);
    }

    @Test
    void testNonSerializableMapAtEndOfChainSurvivesSerialization() throws Exception {
        TestRESTTokenTransformerFactories.resetCounters();
        Path tableRoot = new Path("oss://bucket/db/table");
        Identifier identifier = Identifier.create("db", "table");
        Map<String, String> serverToken = new HashMap<>();
        serverToken.put("fs.oss.endpoint", "oss-cn-hangzhou-internal.aliyuncs.com");
        serverToken.put("test.unique", UUID.randomUUID().toString());
        RESTApi api = mock(RESTApi.class);
        when(api.loadTableToken(identifier))
                .thenReturn(
                        new GetTableTokenResponse(
                                serverToken,
                                System.currentTimeMillis() + Duration.ofHours(6).toMillis()));

        Options options = new Options();
        // test-proxy returns a non-serializable Map view and is last in the chain.
        options.set(DATA_TOKEN_TRANSFORMER, "test-counting,test-proxy");
        options.set("test.proxy.services", "10.2.0.1:80");
        RESTTokenFileIO driverFileIO =
                new RESTTokenFileIO(CatalogContext.create(options), api, identifier, tableRoot);
        RESTToken driverToken = driverFileIO.validToken();
        assertThat(driverToken.token())
                .containsEntry("fs.oss.proxy.services", "10.2.0.1:80")
                .containsEntry("test.transform.count", "1");

        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(driverFileIO);
        }
        RESTTokenFileIO workerFileIO;
        try (ObjectInputStream ois =
                new ObjectInputStream(new ByteArrayInputStream(bos.toByteArray()))) {
            workerFileIO = (RESTTokenFileIO) ois.readObject();
        }
        assertThat(workerFileIO.validToken()).isEqualTo(driverToken);
        assertThat(TestRESTTokenTransformerFactories.TRANSFORM_CALLS.get()).isEqualTo(1);
    }

    @Test
    void testWorkerKeepsJobClassLoaderWhenLoadingTokenOnPaimonThread() throws Exception {
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        ClassLoader jobClassLoader = new JobClassLoader(original);
        Path tableRoot = new Path("oss://bucket/db/table");
        Identifier identifier = Identifier.create("db", "table");
        Options options = new Options();
        options.set(DATA_TOKEN_TRANSFORMER, JobOnlyTokenTransformerFactory.IDENTIFIER);
        RESTTokenFileIO workerFileIO;
        try {
            // Created on the client and deserialized on the worker with the job class loader,
            // without loading a token first (for example an empty lookup table).
            Thread.currentThread().setContextClassLoader(jobClassLoader);
            RESTTokenFileIO driverFileIO =
                    new RESTTokenFileIO(
                            CatalogContext.create(options),
                            mock(RESTApi.class),
                            identifier,
                            tableRoot);
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            try (ObjectOutputStream oos = new ObjectOutputStream(bos)) {
                oos.writeObject(driverFileIO);
            }
            try (ObjectInputStream ois =
                    new ObjectInputStream(new ByteArrayInputStream(bos.toByteArray()))) {
                workerFileIO = (RESTTokenFileIO) ois.readObject();
            }
        } finally {
            Thread.currentThread().setContextClassLoader(original);
        }

        RESTApi workerApi = mock(RESTApi.class);
        when(workerApi.loadTableToken(identifier))
                .thenReturn(
                        new GetTableTokenResponse(
                                Collections.singletonMap("k", "v"),
                                System.currentTimeMillis() + Duration.ofHours(6).toMillis()));
        Field apiField = RESTTokenFileIO.class.getDeclaredField("apiInstance");
        apiField.setAccessible(true);
        apiField.set(workerFileIO, workerApi);

        // The first token load happens later on a thread whose context class loader is Paimon's
        // own, like Flink's async lookup threads, which cannot see the job plugin.
        ClassLoader paimonClassLoader = RESTTokenFileIO.class.getClassLoader();
        Thread.currentThread().setContextClassLoader(paimonClassLoader);
        try {
            // The plugin is found, and is created and run with the job class loader as context
            // class loader so its own service lookups see the job jars.
            assertThat(workerFileIO.validToken().token())
                    .containsEntry("test.job-only", "applied")
                    .containsEntry("test.create-loader", JobClassLoader.class.getName())
                    .containsEntry("test.transform-loader", JobClassLoader.class.getName())
                    .containsEntry("test.job-provider-visible", "true");
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(paimonClassLoader);
        } finally {
            Thread.currentThread().setContextClassLoader(original);
        }
    }

    /**
     * Job class loader that defines {@link JobOnlyTokenTransformerFactory} itself and registers it
     * in its service file, so Paimon's class loader cannot discover it.
     */
    private static class JobClassLoader extends ClassLoader {

        private static final String JOB_ONLY_CLASS = JobOnlyTokenTransformerFactory.class.getName();
        private static final String SERVICE_RESOURCE =
                "META-INF/services/org.apache.paimon.factories.Factory";

        JobClassLoader(ClassLoader parent) {
            super(parent);
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (!JOB_ONLY_CLASS.equals(name)) {
                return super.loadClass(name, resolve);
            }
            synchronized (getClassLoadingLock(name)) {
                Class<?> loaded = findLoadedClass(name);
                if (loaded == null) {
                    byte[] bytes = readResource(name.replace('.', '/') + ".class");
                    loaded = defineClass(name, bytes, 0, bytes.length);
                }
                if (resolve) {
                    resolveClass(loaded);
                }
                return loaded;
            }
        }

        @Override
        public Enumeration<URL> getResources(String name) throws IOException {
            if (!SERVICE_RESOURCE.equals(name)) {
                return super.getResources(name);
            }
            byte[] content = JOB_ONLY_CLASS.getBytes(StandardCharsets.UTF_8);
            URLStreamHandler handler =
                    new URLStreamHandler() {
                        @Override
                        protected URLConnection openConnection(URL u) {
                            return new URLConnection(u) {
                                @Override
                                public void connect() {}

                                @Override
                                public InputStream getInputStream() {
                                    return new ByteArrayInputStream(content);
                                }
                            };
                        }
                    };
            URL url = new URL("memory", "", -1, "/" + SERVICE_RESOURCE, handler);
            return Collections.enumeration(Collections.singletonList(url));
        }

        private byte[] readResource(String resource) throws ClassNotFoundException {
            try (InputStream in = getParent().getResourceAsStream(resource)) {
                if (in == null) {
                    throw new ClassNotFoundException(resource);
                }
                ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                byte[] buffer = new byte[4096];
                int read;
                while ((read = in.read(buffer)) != -1) {
                    bytes.write(buffer, 0, read);
                }
                return bytes.toByteArray();
            } catch (IOException e) {
                throw new ClassNotFoundException(resource, e);
            }
        }
    }
}
