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

package org.apache.paimon.flink;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.BlobDescriptor;
import org.apache.paimon.fs.IsolatedDirectoryFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.utils.UriReaderFactory;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.flink.table.data.GenericMapData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.StringData;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link FlinkRowWrapper}. */
public class FlinkRowWrapperTest {

    @TempDir java.nio.file.Path tempPath;

    private HttpServer httpServer;
    private int httpPort;
    private final AtomicInteger httpRequestCount = new AtomicInteger();

    @BeforeEach
    public void setUpHttpServer() throws Exception {
        httpServer = HttpServer.create(new InetSocketAddress(0), 0);
        httpPort = httpServer.getAddress().getPort();
        httpServer.start();
    }

    @AfterEach
    public void tearDownHttpServer() {
        if (httpServer != null) {
            httpServer.stop(0);
        }
    }

    @Test
    public void testDuplicateDecimalMapKeys() {
        Map<StringData, Integer> map = new LinkedHashMap<>();
        map.put(StringData.fromString("1"), 1);
        map.put(StringData.fromString("1.00"), 2);
        FlinkRowWrapper row = new FlinkRowWrapper(GenericRowData.of(new GenericMapData(map)));
        assertThatThrownBy(() -> row.getMap(0).keyArray().getDecimal(1, 40, 2))
                .hasMessageContaining("Duplicate map key after conversion");
    }

    @Test
    public void testWideDecimalFromString() {
        FlinkRowWrapper row = new FlinkRowWrapper(GenericRowData.of(StringData.fromString("10")));
        assertThat(row.getDecimal(0, 39, 2).toString()).isEqualTo("10.00");
        assertThatThrownBy(() -> row.getDecimal(0, 39, 38))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("overflows DECIMAL(39, 38)");
    }

    @Test
    public void testMissingBlobDescriptorIsNullWhenCheckingEnabled() {
        java.nio.file.Path missing = tempPath.resolve("missing.blob");
        GenericRowData row = descriptorRow(missing, 1);

        FlinkRowWrapper wrapper = wrapper(row, true);

        assertThat(wrapper.isNullAt(0)).isTrue();
    }

    @Test
    public void testExistingBlobDescriptorIsReadableWhenCheckingEnabled() throws Exception {
        byte[] bytes = new byte[] {1, 2, 3};
        java.nio.file.Path blobFile = tempPath.resolve("existing.blob");
        Files.write(blobFile, bytes);
        GenericRowData row = descriptorRow(blobFile, bytes.length);

        FlinkRowWrapper wrapper = wrapper(row, true);

        assertThat(wrapper.isNullAt(0)).isFalse();
        assertThat(wrapper.getBlob(0).toData()).isEqualTo(bytes);
    }

    @Test
    public void testReadBlobWithProvidedUriReaderFactory() throws Exception {
        byte[] bytes = new byte[] {1, 2, 3};
        java.nio.file.Path blobFile = tempPath.resolve("provided-file-io.blob");
        Files.write(blobFile, bytes);
        String blobUri = "isolated://" + blobFile;

        Options options = new Options();
        options.set(IsolatedDirectoryFileIO.ROOT_DIR, "isolated://" + tempPath);
        IsolatedDirectoryFileIO fileIO = new IsolatedDirectoryFileIO();
        fileIO.configure(CatalogContext.create(options));
        UriReaderFactory readerFactory = UriReaderFactory.fromFileIO(fileIO);

        FlinkRowWrapper wrapper =
                FlinkRowWrapper.fromUriReaderFactory(
                        descriptorRow(blobUri, bytes.length),
                        readerFactory,
                        false,
                        false,
                        Collections.singleton(0));

        assertThat(wrapper.getBlob(0).toData()).isEqualTo(bytes);
    }

    @Test
    public void testHttpBlobDescriptorWithNonBlobColumnBeforeSkipsExistsCheck() throws Exception {
        httpServer.createContext(
                "/missing.jpg",
                exchange -> {
                    httpRequestCount.incrementAndGet();
                    sendResponse(exchange, 404, new byte[0]);
                });
        GenericRowData row =
                GenericRowData.of(
                        1,
                        new BlobDescriptor("http://127.0.0.1:" + httpPort + "/missing.jpg", 0, 1)
                                .serialize());

        FlinkRowWrapper wrapper = wrapper(row, true, Collections.singleton(1));

        assertThat(wrapper.isNullAt(0)).isFalse();
        assertThat(wrapper.getInt(0)).isEqualTo(1);
        assertThat(wrapper.isNullAt(1)).isFalse();
        assertThat(httpRequestCount).hasValue(0);
    }

    @Test
    public void testMissingHttpBlobDescriptorIsDeferredToWriter() throws Exception {
        httpServer.createContext(
                "/missing.jpg",
                exchange -> {
                    httpRequestCount.incrementAndGet();
                    sendResponse(exchange, 404, new byte[0]);
                });
        GenericRowData row = descriptorRow("http://127.0.0.1:" + httpPort + "/missing.jpg", 1);

        FlinkRowWrapper wrapper = wrapper(row, true);

        assertThat(wrapper.isNullAt(0)).isFalse();
        assertThat(httpRequestCount).hasValue(0);
    }

    @Test
    public void testExistingHttpBlobDescriptorSkipsExistsCheck() throws Exception {
        byte[] bytes = new byte[] {1, 2, 3};
        httpServer.createContext(
                "/ok.jpg",
                exchange -> {
                    httpRequestCount.incrementAndGet();
                    sendResponse(exchange, 200, bytes);
                });
        GenericRowData row =
                descriptorRow("http://127.0.0.1:" + httpPort + "/ok.jpg", bytes.length);

        FlinkRowWrapper wrapper = wrapper(row, true);

        assertThat(wrapper.isNullAt(0)).isFalse();
        assertThat(httpRequestCount).hasValue(0);
    }

    @Test
    public void testUppercaseHttpSchemeSkipsExistsCheck() throws Exception {
        httpServer.createContext(
                "/missing.jpg",
                exchange -> {
                    httpRequestCount.incrementAndGet();
                    sendResponse(exchange, 404, new byte[0]);
                });
        GenericRowData row = descriptorRow("HTTP://127.0.0.1:" + httpPort + "/missing.jpg", 1);

        FlinkRowWrapper wrapper = wrapper(row, true);

        assertThat(wrapper.isNullAt(0)).isFalse();
        assertThat(httpRequestCount).hasValue(0);
    }

    @Test
    public void testInlineHttpBlobDescriptorRetainsExistsCheck() throws Exception {
        httpServer.createContext(
                "/missing-inline.jpg",
                exchange -> {
                    httpRequestCount.incrementAndGet();
                    sendResponse(exchange, 404, new byte[0]);
                });
        GenericRowData row =
                descriptorRow("http://127.0.0.1:" + httpPort + "/missing-inline.jpg", 1);

        FlinkRowWrapper wrapper =
                wrapper(row, true, false, Collections.singleton(0), Collections.emptySet());

        assertThat(wrapper.isNullAt(0)).isTrue();
        assertThat(httpRequestCount).hasValue(2);
    }

    @Test
    public void testMissingBlobDescriptorUsesDefaultBehaviorWithoutChecking() {
        java.nio.file.Path missing = tempPath.resolve("missing.blob");
        GenericRowData row = descriptorRow(missing, 1);

        FlinkRowWrapper wrapper = wrapper(row, false);
        Blob blob = wrapper.getBlob(0);

        assertThat(wrapper.isNullAt(0)).isFalse();
        assertThat(blob).isNotNull();
    }

    @Test
    public void testInvalidUriDefersExistsCheckWhenFetchFailureEnabled() {
        GenericRowData row =
                descriptorRow("https://img.alicdn.com/imgextra/##1304008055350781673", 1);

        FlinkRowWrapper wrapper = wrapper(row, true, true);

        assertThat(wrapper.isNullAt(0)).isFalse();
    }

    @Test
    public void testInvalidHttpUriIsDeferredToWriterWhenFetchFailureDisabled() {
        GenericRowData row =
                descriptorRow("https://img.alicdn.com/imgextra/##1304008055350781673", 1);

        FlinkRowWrapper wrapper = wrapper(row, true, false);

        assertThat(wrapper.isNullAt(0)).isFalse();
    }

    @Test
    public void testHttpBadRequestSkipsExistsCheckWhenFetchFailureEnabled() throws Exception {
        httpServer.createContext(
                "/bad.jpg",
                exchange -> {
                    httpRequestCount.incrementAndGet();
                    sendResponse(exchange, 400, new byte[0]);
                });
        GenericRowData row = descriptorRow("http://127.0.0.1:" + httpPort + "/bad.jpg", 1);

        FlinkRowWrapper wrapper = wrapper(row, true, true);

        assertThat(wrapper.isNullAt(0)).isFalse();
        assertThat(httpRequestCount).hasValue(0);
    }

    @Test
    public void testHttpBadRequestIsDeferredToWriterWhenFetchFailureDisabled() throws Exception {
        httpServer.createContext(
                "/bad.jpg",
                exchange -> {
                    httpRequestCount.incrementAndGet();
                    sendResponse(exchange, 400, new byte[0]);
                });
        GenericRowData row = descriptorRow("http://127.0.0.1:" + httpPort + "/bad.jpg", 1);

        FlinkRowWrapper wrapper = wrapper(row, true, false);

        assertThat(wrapper.isNullAt(0)).isFalse();
        assertThat(httpRequestCount).hasValue(0);
    }

    private GenericRowData descriptorRow(java.nio.file.Path path, long length) {
        return descriptorRow(path.toUri().toString(), length);
    }

    private GenericRowData descriptorRow(String uri, long length) {
        return GenericRowData.of(new BlobDescriptor(uri, 0, length).serialize());
    }

    private static void sendResponse(HttpExchange exchange, int statusCode, byte[] body)
            throws IOException {
        boolean headRequest = "HEAD".equals(exchange.getRequestMethod());
        long responseLength = headRequest ? -1 : body.length;
        exchange.sendResponseHeaders(statusCode, responseLength);
        if (!headRequest && body.length > 0) {
            try (OutputStream outputStream = exchange.getResponseBody()) {
                outputStream.write(body);
            }
        } else {
            exchange.close();
        }
    }

    private FlinkRowWrapper wrapper(GenericRowData row, boolean checkBlobDescriptorExists) {
        return wrapper(row, checkBlobDescriptorExists, false);
    }

    private FlinkRowWrapper wrapper(
            GenericRowData row,
            boolean checkBlobDescriptorExists,
            boolean writeNullOnFetchFailure) {
        return wrapper(
                row, checkBlobDescriptorExists, writeNullOnFetchFailure, Collections.singleton(0));
    }

    private FlinkRowWrapper wrapper(
            GenericRowData row, boolean checkBlobDescriptorExists, Set<Integer> blobFields) {
        return wrapper(row, checkBlobDescriptorExists, false, blobFields);
    }

    private FlinkRowWrapper wrapper(
            GenericRowData row,
            boolean checkBlobDescriptorExists,
            boolean writeNullOnFetchFailure,
            Set<Integer> blobFields) {
        return wrapper(
                row, checkBlobDescriptorExists, writeNullOnFetchFailure, blobFields, blobFields);
    }

    private FlinkRowWrapper wrapper(
            GenericRowData row,
            boolean checkBlobDescriptorExists,
            boolean writeNullOnFetchFailure,
            Set<Integer> blobFields,
            Set<Integer> materializedBlobFields) {
        return FlinkRowWrapper.fromUriReaderFactory(
                row,
                new UriReaderFactory(CatalogContext.create(new Options())),
                checkBlobDescriptorExists,
                writeNullOnFetchFailure,
                blobFields,
                materializedBlobFields);
    }
}
