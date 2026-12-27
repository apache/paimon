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

package org.apache.paimon.s3;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.RenamingSnapshotCommit;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PluginFileIO;
import org.apache.paimon.operation.Lock;
import org.apache.paimon.utils.SnapshotManager;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.s3a.S3AFileSystem;
import org.apache.http.impl.io.ChunkedInputStream;
import org.apache.http.impl.io.HttpTransportMetricsImpl;
import org.apache.http.impl.io.SessionInputBufferImpl;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.paimon.utils.IOUtils.readFully;
import static org.assertj.core.api.Assertions.assertThat;

class S3SnapshotPublicationTest {

    @Test
    void testCommitRecoversAfterS3PersistsSnapshotAndReturns503(@TempDir java.nio.file.Path tempDir)
            throws Exception {
        Path table = new Path("s3a://bucket/table");
        Snapshot snapshot =
                new Snapshot(
                        1L,
                        0L,
                        "base",
                        null,
                        "delta",
                        null,
                        null,
                        null,
                        null,
                        "writer",
                        null,
                        1L,
                        Snapshot.CommitKind.APPEND,
                        0L,
                        1L,
                        1L,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null);
        SnapshotEndpoint endpoint = new SnapshotEndpoint();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", endpoint::handle);
        server.start();

        try (S3AFileSystem fs = new S3AFileSystem()) {
            Configuration config = new Configuration(false);
            config.set("hadoop.tmp.dir", tempDir.toString());
            config.set("fs.s3a.endpoint", "http://127.0.0.1:" + server.getAddress().getPort());
            config.set("fs.s3a.endpoint.region", "us-east-1");
            config.set("fs.s3a.access.key", "test-access");
            config.set("fs.s3a.secret.key", "test-secret");
            config.set(
                    "fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider");
            config.setBoolean("fs.s3a.path.style.access", true);
            config.setInt("fs.s3a.bucket.probe", 0);
            config.setBoolean("fs.s3a.create.conditional.enabled", true);
            fs.initialize(table.toUri(), config);

            FileIO fileIO = pluginFileIO(fs);
            SnapshotManager manager = new SnapshotManager(fileIO, table, null, null, null);
            try (RenamingSnapshotCommit commit =
                    new RenamingSnapshotCommit(manager, Lock.empty())) {
                assertThat(commit.commit(null, snapshot, manager.branch(), Collections.emptyList()))
                        .isTrue();
            }

            assertThat(endpoint.conditions).containsExactly("*", "*");
            assertThat(endpoint.payloads).containsExactly(snapshot.toJson(), snapshot.toJson());
            assertThat(new String(endpoint.persisted, UTF_8)).isEqualTo(snapshot.toJson());
            assertThat(endpoint.snapshotReads).hasValue(1);
            assertThat(endpoint.latestHint).isEqualTo("1");
        } finally {
            server.stop(0);
        }
    }

    private static FileIO pluginFileIO(S3AFileSystem fs) {
        return new PluginFileIO() {
            @Override
            public boolean isObjectStore() {
                return true;
            }

            @Override
            protected FileIO createFileIO(Path path) {
                return new S3FileIO() {
                    @Override
                    protected FileSystem getFileSystem(org.apache.hadoop.fs.Path path) {
                        return fs;
                    }
                };
            }

            @Override
            protected ClassLoader pluginClassLoader() {
                return S3FileIO.class.getClassLoader();
            }
        };
    }

    private static class SnapshotEndpoint {
        private static final String SNAPSHOT = "/bucket/table/snapshot/snapshot-1";
        private static final String LATEST = "/bucket/table/snapshot/LATEST";

        private final List<String> conditions = new CopyOnWriteArrayList<>();
        private final List<String> payloads = new CopyOnWriteArrayList<>();
        private final AtomicInteger snapshotReads = new AtomicInteger();
        private volatile byte[] persisted;
        private volatile String latestHint;

        private void handle(HttpExchange exchange) throws IOException {
            try {
                String path = exchange.getRequestURI().getPath();
                String method = exchange.getRequestMethod();
                if ("PUT".equals(method) && SNAPSHOT.equals(path)) {
                    putSnapshot(exchange);
                } else if ("PUT".equals(method) && LATEST.equals(path)) {
                    latestHint = new String(readObject(exchange), UTF_8);
                    exchange.sendResponseHeaders(200, -1);
                } else if ("HEAD".equals(method) && SNAPSHOT.equals(path) && persisted != null) {
                    snapshotHeaders(exchange);
                    exchange.sendResponseHeaders(200, -1);
                } else if ("GET".equals(method) && SNAPSHOT.equals(path) && persisted != null) {
                    snapshotReads.incrementAndGet();
                    snapshotHeaders(exchange);
                    respond(exchange, 200, persisted);
                } else if ("GET".equals(method) && "/bucket".equals(path)) {
                    respondXml(
                            exchange,
                            200,
                            "<ListBucketResult><Name>bucket</Name><IsTruncated>false</IsTruncated>"
                                    + "</ListBucketResult>");
                } else if ("HEAD".equals(method)) {
                    exchange.sendResponseHeaders(404, -1);
                } else {
                    exchange.sendResponseHeaders(400, -1);
                }
            } finally {
                exchange.close();
            }
        }

        private void putSnapshot(HttpExchange exchange) throws IOException {
            String condition = exchange.getRequestHeaders().getFirst("If-None-Match");
            byte[] body = readObject(exchange);
            conditions.add(condition);
            payloads.add(new String(body, UTF_8));
            if (!"*".equals(condition)) {
                exchange.sendResponseHeaders(400, -1);
            } else if (persisted == null) {
                persisted = body;
                respondXml(exchange, 503, "<Error><Code>ServiceUnavailable</Code></Error>");
            } else {
                respondXml(exchange, 412, "<Error><Code>PreconditionFailed</Code></Error>");
            }
        }

        private static byte[] readObject(HttpExchange exchange) throws IOException {
            InputStream body = exchange.getRequestBody();
            if (exchange.getRequestHeaders().getFirst("X-Amz-Decoded-Content-Length") != null) {
                SessionInputBufferImpl input =
                        new SessionInputBufferImpl(new HttpTransportMetricsImpl(), 8192);
                input.bind(body);
                body = new ChunkedInputStream(input);
            }
            return readFully(body, false);
        }

        private void snapshotHeaders(HttpExchange exchange) {
            exchange.getResponseHeaders().set("ETag", "\"snapshot\"");
            exchange.getResponseHeaders().set("Content-Length", String.valueOf(persisted.length));
            exchange.getResponseHeaders().set("Last-Modified", "Tue, 01 Jul 2025 00:00:00 GMT");
        }

        private static void respondXml(HttpExchange exchange, int status, String xml)
                throws IOException {
            exchange.getResponseHeaders().set("Content-Type", "application/xml");
            respond(exchange, status, xml.getBytes(UTF_8));
        }

        private static void respond(HttpExchange exchange, int status, byte[] body)
                throws IOException {
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
        }
    }
}
