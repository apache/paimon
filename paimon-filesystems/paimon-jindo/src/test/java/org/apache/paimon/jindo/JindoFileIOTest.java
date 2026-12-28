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

package org.apache.paimon.jindo;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.data.BlobDescriptor;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.RemoteIterator;
import org.apache.paimon.fs.RenamingTwoPhaseOutputStream;
import org.apache.paimon.fs.TwoPhaseOutputStream;
import org.apache.paimon.options.Options;
import org.apache.paimon.utils.Pair;

import com.aliyun.jindodata.common.JindoHadoopSystem;
import com.aliyun.jindodata.store.JindoMpuStore;
import com.aliyun.jindodata.types.JindoHadoopFileStatus;
import com.aliyun.oss.ClientConfiguration;
import com.aliyun.oss.HttpMethod;
import com.aliyun.oss.OSSClient;
import com.aliyun.oss.model.ObjectMetadata;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.security.alias.AbstractJavaKeyStoreProvider;
import org.apache.hadoop.security.alias.CredentialProvider;
import org.apache.hadoop.security.alias.CredentialProviderFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.URI;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Date;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests for {@link JindoFileIO}. */
public class JindoFileIOTest {

    private static final String SHOW_DIR_TIMESTAMP = "fs.oss.show-dir-timestamp";

    @Test
    public void testDisableDirectoryTimestampByDefault() {
        JindoFileIO fileIO = new JindoFileIO();
        fileIO.configure(CatalogContext.create(new Options()));

        assertThat(
                        fileIO.hadoopOptions(new Path("oss://bucket/table"), "meta")
                                .get(SHOW_DIR_TIMESTAMP))
                .isEqualTo("false");
    }

    @Test
    public void testKeepExplicitDirectoryTimestampSetting() {
        Options options = new Options();
        options.set(SHOW_DIR_TIMESTAMP, "true");
        JindoFileIO fileIO = new JindoFileIO();
        fileIO.configure(CatalogContext.create(options));

        assertThat(
                        fileIO.hadoopOptions(new Path("oss://bucket/table"), "meta")
                                .get(SHOW_DIR_TIMESTAMP))
                .isEqualTo("true");
    }

    @Test
    public void testFilterHadoopConfExcludesUnrelatedKeysAndPreservesJindoKeys() {
        Configuration hadoopConf = new Configuration();
        // Jindo-relevant configs
        hadoopConf.set("fs.oss.endpoint", "oss-cn-hangzhou.aliyuncs.com");
        hadoopConf.set(
                "fs.oss.credentials.provider",
                "com.aliyun.jindodata.oss.auth.EcsStsCredentialsProvider");
        hadoopConf.set("fs.dls.endpoint", "cn-hangzhou.oss-dls.aliyuncs.com");
        hadoopConf.set("fs.xengine", "jindocache");
        hadoopConf.set("jindo.common.accessKeyId", "common-ak");
        hadoopConf.set("assume.role.roleArn", "acs:ram::123456:role/test");
        hadoopConf.set("aliyun.oss.provider.url", "http://127.0.0.1/oss-sts");
        hadoopConf.set("dlf.catalog.clg-1.endpoint", "dlf.example.com");
        hadoopConf.set("hadoop.security.credential.provider.path", "jceks://file/tmp/creds.jceks");
        hadoopConf.set(
                AbstractJavaKeyStoreProvider.CREDENTIAL_PASSWORD_FILE_KEY,
                "/tmp/jceks-password.txt");
        hadoopConf.set("hadoop.security.credential.clear-text-fallback", "false");

        // Unrelated engine / session configs
        hadoopConf.set("hive.query.id", "query-12345");
        hadoopConf.set("hive.session.id", "session-67890");
        hadoopConf.set("mapreduce.job.name", "job-1");
        hadoopConf.set("yarn.resourcemanager.address", "rm:8032");
        hadoopConf.set("spark.app.id", "app-1");

        JindoFileIO fileIO = new JindoFileIO();
        fileIO.configure(CatalogContext.create(new Options(), hadoopConf));

        Options actual = fileIO.hadoopOptions(new Path("oss://bucket/table"), "meta");
        assertThat(actual.get("fs.oss.endpoint")).isEqualTo("oss-cn-hangzhou.aliyuncs.com");
        assertThat(actual.get("fs.oss.credentials.provider"))
                .isEqualTo("com.aliyun.jindodata.oss.auth.EcsStsCredentialsProvider");
        assertThat(actual.get("fs.dls.endpoint")).isEqualTo("cn-hangzhou.oss-dls.aliyuncs.com");
        assertThat(actual.get("fs.xengine")).isEqualTo("jindocache");
        assertThat(actual.get("jindo.common.accessKeyId")).isEqualTo("common-ak");
        assertThat(actual.get("assume.role.roleArn")).isEqualTo("acs:ram::123456:role/test");
        assertThat(actual.get("aliyun.oss.provider.url")).isEqualTo("http://127.0.0.1/oss-sts");
        assertThat(actual.get("dlf.catalog.clg-1.endpoint")).isEqualTo("dlf.example.com");
        assertThat(actual.get("hadoop.security.credential.provider.path"))
                .isEqualTo("jceks://file/tmp/creds.jceks");
        assertThat(actual.get(AbstractJavaKeyStoreProvider.CREDENTIAL_PASSWORD_FILE_KEY))
                .isEqualTo("/tmp/jceks-password.txt");
        assertThat(actual.get("hadoop.security.credential.clear-text-fallback")).isEqualTo("false");

        assertThat(actual.containsKey("hive.query.id")).isFalse();
        assertThat(actual.containsKey("hive.session.id")).isFalse();
        assertThat(actual.containsKey("mapreduce.job.name")).isFalse();
        assertThat(actual.containsKey("yarn.resourcemanager.address")).isFalse();
        assertThat(actual.containsKey("spark.app.id")).isFalse();
        assertThat(actual.containsKey("hadoop.tmp.dir")).isFalse();
    }

    @Test
    public void testHadoopConfVariableSubstitutionResolvedBeforeFiltering() {
        Configuration hadoopConf = new Configuration(false);
        hadoopConf.set("hadoop.tmp.dir", "/var/tmp/hadoop");
        hadoopConf.set("fs.oss.tmp.data.dirs", "${hadoop.tmp.dir}/oss");

        JindoFileIO fileIO = new JindoFileIO();
        fileIO.configure(CatalogContext.create(new Options(), hadoopConf));

        Options actual = fileIO.hadoopOptions(new Path("oss://bucket/table"), "meta");
        assertThat(actual.get("fs.oss.tmp.data.dirs")).isEqualTo("/var/tmp/hadoop/oss");
        assertThat(actual.containsKey("hadoop.tmp.dir")).isFalse();
    }

    @Test
    public void testCatalogOptionsTakePrecedenceOverHadoopConf() {
        Options options = new Options();
        options.set("fs.oss.endpoint", "catalog-endpoint.oss.aliyuncs.com");
        options.set(SHOW_DIR_TIMESTAMP, "true");

        Configuration hadoopConf = new Configuration(false);
        hadoopConf.set("fs.oss.endpoint", "hadoop-endpoint.oss.aliyuncs.com");
        hadoopConf.set(SHOW_DIR_TIMESTAMP, "false");
        hadoopConf.set("fs.oss.accesskeyid", "hadoop-ak");
        hadoopConf.set(
                "fs.oss.credentials.provider",
                "com.aliyun.jindodata.oss.auth.EcsStsCredentialsProvider");

        JindoFileIO fileIO = new JindoFileIO();
        fileIO.configure(CatalogContext.create(options, hadoopConf));

        Options actual = fileIO.hadoopOptions(new Path("oss://bucket/table"), "meta");
        assertThat(actual.get("fs.oss.endpoint")).isEqualTo("catalog-endpoint.oss.aliyuncs.com");
        assertThat(actual.get(SHOW_DIR_TIMESTAMP)).isEqualTo("true");
        assertThat(actual.get("fs.oss.accessKeyId")).isEqualTo("hadoop-ak");
        assertThat(actual.get("fs.oss.credentials.provider"))
                .isEqualTo("com.aliyun.jindodata.oss.auth.EcsStsCredentialsProvider");
    }

    @Test
    public void testUnrelatedHadoopConfDifferencesShareSameCacheKey() {
        Configuration conf1 = new Configuration();
        conf1.set("fs.oss.endpoint", "oss-cn-hangzhou.aliyuncs.com");
        conf1.set("hive.query.id", "query-1");
        conf1.set("hive.session.id", "session-1");
        conf1.set("mapreduce.job.id", "job-1");

        Configuration conf2 = new Configuration();
        conf2.set("fs.oss.endpoint", "oss-cn-hangzhou.aliyuncs.com");
        conf2.set("hive.query.id", "query-2");
        conf2.set("hive.session.id", "session-2");
        conf2.set("mapreduce.job.id", "job-2");

        Configuration conf3 = new Configuration();
        conf3.set("fs.oss.endpoint", "oss-cn-shanghai.aliyuncs.com");

        JindoFileIO io1 = new JindoFileIO();
        io1.configure(CatalogContext.create(new Options(), conf1));
        JindoFileIO io2 = new JindoFileIO();
        io2.configure(CatalogContext.create(new Options(), conf2));
        JindoFileIO io3 = new JindoFileIO();
        io3.configure(CatalogContext.create(new Options(), conf3));

        Path path = new Path("oss://bucket/table");
        JindoFileIO.CacheKey key1 =
                new JindoFileIO.CacheKey(io1.hadoopOptions(path, "meta"), "oss", "bucket");
        JindoFileIO.CacheKey key2 =
                new JindoFileIO.CacheKey(io2.hadoopOptions(path, "meta"), "oss", "bucket");
        JindoFileIO.CacheKey key3 =
                new JindoFileIO.CacheKey(io3.hadoopOptions(path, "meta"), "oss", "bucket");

        assertThat(key1).isEqualTo(key2);
        assertThat(key1.hashCode()).isEqualTo(key2.hashCode());
        assertThat(key1).isNotEqualTo(key3);
    }

    @Test
    public void testNonDefaultPasswordJceksWorksAfterHadoopConfFiltering(
            @TempDir java.nio.file.Path tempDir) throws Exception {
        String passwordFileName = "jceks.pass";
        Files.write(
                tempDir.resolve(passwordFileName),
                "custom-keystore-password".getBytes(StandardCharsets.UTF_8));
        java.nio.file.Path keystoreFile = tempDir.resolve("creds.jceks");
        String providerPath = "localjceks://file" + keystoreFile.toAbsolutePath().toUri().getPath();

        ClassLoader previousCl = Thread.currentThread().getContextClassLoader();
        try (URLClassLoader testCl =
                new URLClassLoader(new URL[] {tempDir.toUri().toURL()}, previousCl)) {
            Thread.currentThread().setContextClassLoader(testCl);

            Configuration writerConf = new Configuration(false);
            writerConf.set(CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH, providerPath);
            writerConf.set(
                    AbstractJavaKeyStoreProvider.CREDENTIAL_PASSWORD_FILE_KEY, passwordFileName);
            List<CredentialProvider> providers = CredentialProviderFactory.getProviders(writerConf);
            assertThat(providers).hasSize(1);
            providers
                    .get(0)
                    .createCredentialEntry("fs.oss.accessKeySecret", "secret-val".toCharArray());
            providers.get(0).flush();

            // Verify opening without password-file fails (non-default password is required).
            Configuration missingPassConf = new Configuration(false);
            missingPassConf.set(CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH, providerPath);
            assertThatThrownBy(() -> missingPassConf.getPassword("fs.oss.accessKeySecret"))
                    .isInstanceOf(IOException.class);

            Configuration hadoopConf = new Configuration();
            hadoopConf.set(CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH, providerPath);
            hadoopConf.set(
                    AbstractJavaKeyStoreProvider.CREDENTIAL_PASSWORD_FILE_KEY, passwordFileName);
            hadoopConf.set("hive.query.id", "query-jceks");

            JindoFileIO fileIO = new JindoFileIO();
            fileIO.configure(CatalogContext.create(new Options(), hadoopConf));

            Options filtered = fileIO.hadoopOptions(new Path("oss://bucket/table"), "meta");
            Configuration rebuilt = new Configuration(false);
            filtered.toMap().forEach(rebuilt::set);

            char[] secret = rebuilt.getPassword("fs.oss.accessKeySecret");
            assertThat(secret).isNotNull();
            assertThat(new String(secret)).isEqualTo("secret-val");
            assertThat(rebuilt.get("hive.query.id")).isNull();
        } finally {
            Thread.currentThread().setContextClassLoader(previousCl);
        }
    }

    @Test
    public void testCreateBlobClientUsesConfiguredSts() {
        Options options = new Options();
        options.set("fs.oss.endpoint", "oss.example.com");
        options.set("fs.oss.region", "cn-hangzhou");
        options.set("fs.oss.accessKeyId", "access-key");
        options.set("fs.oss.accessKeySecret", "access-secret");
        options.set("fs.oss.securityToken", "security-token");

        OSSClient client = JindoBlobPresigner.createBlobClient(options);
        try {
            assertThat(client.getEndpoint()).isEqualTo(URI.create("https://oss.example.com"));
            assertThat(client.getObjectOperation().getRegion()).isEqualTo("cn-hangzhou");
            assertThat(client.getCredentialsProvider().getCredentials().getAccessKeyId())
                    .isEqualTo("access-key");
            assertThat(client.getCredentialsProvider().getCredentials().getSecretAccessKey())
                    .isEqualTo("access-secret");
            assertThat(client.getCredentialsProvider().getCredentials().getSecurityToken())
                    .isEqualTo("security-token");
            URL signedUrl =
                    client.generatePresignedUrl(
                            "bucket", "object", new Date(System.currentTimeMillis() + 60_000));
            assertThat(signedUrl.getProtocol()).isEqualTo("https");
            assertThat(signedUrl.getHost()).isEqualTo("bucket.oss.example.com");
            assertThat(signedUrl.getPath()).isEqualTo("/object");
            assertThat(signedUrl.getQuery())
                    .contains(
                            "OSSAccessKeyId=access-key",
                            "Signature=",
                            "security-token=security-token");
        } finally {
            client.shutdown();
        }
    }

    @Test
    public void testCreateBlobPresignedUrlUsesOssClient() throws Exception {
        OSSClient client = mock(OSSClient.class);
        Path tableRoot = new Path("oss://bucket/table");
        BlobDescriptor descriptor = new BlobDescriptor("oss://bucket/table/data/file", 10, 20);
        ObjectMetadata metadata = new ObjectMetadata();
        metadata.setContentLength(20);
        metadata.setContentType("application/octet-stream");
        metadata.addUserMetadata(
                "paimon-blob-descriptor-sha256", sha256Hex(descriptor.serialize()));
        when(client.headObject(eq("bucket"), contains("_bloburl_"))).thenReturn(metadata);
        when(client.getEndpoint()).thenReturn(URI.create("https://oss.example.com"));
        when(client.getClientConfiguration()).thenReturn(new ClientConfiguration());
        when(client.generatePresignedUrl(eq("bucket"), anyString(), any(), eq(HttpMethod.GET)))
                .thenAnswer(
                        invocation ->
                                new URL(
                                        "https://bucket.oss.example.com/"
                                                + invocation.getArgument(1)));

        JindoFileIO fileIO = new JindoFileIO(new JindoBlobPresigner(client));
        assertThat(fileIO.createBlobPresignedUrl(tableRoot, descriptor, Duration.ofHours(1)))
                .startsWith("https://bucket.oss.example.com/table/data/_bloburl_");

        fileIO.close();
        verify(client).shutdown();
    }

    @Test
    public void testOverwriteFileUtf8PreservesTagOnFailure(@TempDir java.nio.file.Path dir)
            throws IOException {
        JindoHadoopSystem fs = mock(JindoHadoopSystem.class);
        JindoMpuStore store = mock(JindoMpuStore.class);
        Path path = new Path("oss://bucket/table/tag/tag-release");
        org.apache.hadoop.fs.Path target = new org.apache.hadoop.fs.Path(path.toUri());
        when(fs.getMpuStore(target)).thenReturn(store);
        JindoFileIO io = new TestingJindoFileIO(fs, target);
        java.nio.file.Path tag =
                Files.write(dir.resolve("tag-release"), "old".getBytes(StandardCharsets.UTF_8));
        IOException failure = new IOException("Injected write failure");

        // The stream accepts one byte before failing and publishes it on close.
        OutputStream stream =
                new OutputStream() {
                    private byte first;

                    @Override
                    public void write(int b) throws IOException {
                        first = (byte) b;
                        throw failure;
                    }

                    @Override
                    public void close() throws IOException {
                        Files.write(tag, new byte[] {first});
                    }
                };
        when(fs.create(target, true)).thenReturn(new FSDataOutputStream(stream, null));
        doThrow(failure)
                .doAnswer(
                        call -> {
                            ByteBuffer buffer = call.getArgument(1);
                            assertThat(buffer.isDirect()).isTrue();
                            byte[] bytes = new byte[buffer.remaining()];
                            buffer.get(bytes);
                            Files.write(tag, bytes);
                            return null;
                        })
                .when(store)
                .putObject(eq(target), any(ByteBuffer.class));

        String content = "release-✓";
        assertThatThrownBy(() -> io.overwriteFileUtf8(path, content)).isSameAs(failure);
        assertThat(Files.readAllBytes(tag)).isEqualTo("old".getBytes(StandardCharsets.UTF_8));

        io.overwriteFileUtf8(path, content);
        assertThat(Files.readAllBytes(tag)).isEqualTo(content.getBytes(StandardCharsets.UTF_8));
        verify(store, times(2)).putObject(eq(target), any(ByteBuffer.class));
        verify(fs, never()).create(any(), eq(true));
    }

    @Test
    public void testOverwriteFileUtf8WithoutMpuStore() throws IOException {
        JindoHadoopSystem fs = mock(JindoHadoopSystem.class);
        Path path = new Path("dls://bucket/table/snapshot/LATEST");
        org.apache.hadoop.fs.Path target = new org.apache.hadoop.fs.Path(path.toUri());
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        FSDataOutputStream stream = spy(new FSDataOutputStream(bytes, null));
        when(fs.create(target, true)).thenReturn(stream);

        new TestingJindoFileIO(fs, target).overwriteFileUtf8(path, "42");

        assertThat(bytes.toByteArray()).isEqualTo("42".getBytes(StandardCharsets.UTF_8));
        verify(stream).close();
    }

    @Test
    public void testFallbackToRenamingWhenMultipartUploadUnsupported() throws Exception {
        JindoHadoopSystem fs = mock(JindoHadoopSystem.class);
        org.apache.hadoop.fs.Path hadoopPath = mock(org.apache.hadoop.fs.Path.class);
        when(fs.exists(any())).thenReturn(false);
        when(fs.getMpuStore(any())).thenReturn(null);
        when(fs.create(any(), eq(false))).thenReturn(mock(FSDataOutputStream.class));

        JindoFileIO fileIO = new TestingJindoFileIO(fs, hadoopPath);
        TwoPhaseOutputStream stream =
                fileIO.newTwoPhaseOutputStream(
                        new Path("oss://bucket.cn-hangzhou.oss-dls.aliyuncs.com/table/file"),
                        false);

        assertThat(stream).isInstanceOf(RenamingTwoPhaseOutputStream.class);
        stream.close();
        verify(fs).getMpuStore(hadoopPath);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "oss://bucket/dir",
                "oss://bucket/dir/",
                "oss://bucket/",
                "oss://bucket/hour=12%253A00/"
            })
    public void testDirectoryListingsWithStorageClass(String uri) throws IOException {
        Path path = new Path(URI.create(uri));
        org.apache.hadoop.fs.Path dir = new org.apache.hadoop.fs.Path(path.toUri());
        JindoHadoopSystem fs = mock(JindoHadoopSystem.class);
        when(fs.getUri()).thenReturn(URI.create("oss://bucket"));
        when(fs.makeQualified(dir)).thenReturn(dir);
        @SuppressWarnings("unchecked")
        org.apache.hadoop.fs.RemoteIterator<org.apache.hadoop.fs.FileStatus> page =
                mock(org.apache.hadoop.fs.RemoteIterator.class);
        when(fs.listStatusIterator(dir)).thenReturn(page);
        JindoHadoopFileStatus archive =
                listedStatus(new org.apache.hadoop.fs.Path(dir, "file"), false, "Archive");
        JindoHadoopFileStatus unknown =
                listedStatus(new org.apache.hadoop.fs.Path(dir, "unknown"), false, "Unknown");
        JindoHadoopFileStatus subdir =
                listedStatus(new org.apache.hadoop.fs.Path(dir, "subdir"), true, "Standard");
        when(page.next()).thenReturn(archive, unknown, subdir);
        when(fs.listStatus(dir)).thenReturn(new JindoHadoopFileStatus[] {archive, unknown, subdir});
        IOException failure = new IOException("Failed to list next page");
        when(page.hasNext()).thenThrow(failure);

        JindoFileIO fileIO = spy(new JindoFileIO());
        doReturn(fs).when(fileIO).getFileSystem(dir, false);
        assertThat(fileIO.listStatus(path))
                .extracting(FileStatus::getStorageClass)
                .containsExactly("Archive", null, null);
        RemoteIterator<FileStatus> entries = fileIO.listStatusIterative(path);
        verify(page, never()).next();
        assertThat(entries.next().getStorageClass()).isEqualTo("Archive");
        assertThat(entries.next().getStorageClass()).isNull();
        FileStatus directory = entries.next();
        assertThat(directory.isDir()).isTrue();
        assertThat(directory.getStorageClass()).isNull();
        assertThatThrownBy(entries::hasNext).isSameAs(failure);
        verify(fs, never()).getFileStatus(any());
    }

    @Test
    public void testListingFileDoesNotExposeDefaultStorageClass() throws IOException {
        org.apache.hadoop.fs.Path file = new org.apache.hadoop.fs.Path("oss://bucket/file");
        JindoHadoopSystem fs = mock(JindoHadoopSystem.class);
        when(fs.getUri()).thenReturn(URI.create("oss://bucket"));
        when(fs.makeQualified(file)).thenReturn(file);
        @SuppressWarnings("unchecked")
        org.apache.hadoop.fs.RemoteIterator<org.apache.hadoop.fs.FileStatus> entries =
                mock(org.apache.hadoop.fs.RemoteIterator.class);
        JindoHadoopFileStatus basic = listedStatus(file, false, "Standard");
        when(entries.next()).thenReturn(basic);
        when(fs.listStatusIterator(file)).thenReturn(entries);
        when(fs.getFileStatus(file)).thenReturn(basic);
        when(fs.listStatus(file)).thenReturn(new JindoHadoopFileStatus[] {basic});

        JindoFileIO fileIO = new TestingJindoFileIO(fs, file);
        Path path = new Path(file.toUri());
        FileStatus listed = fileIO.listStatusIterative(path).next();
        assertThat(listed.getPath()).isEqualTo(path);
        assertThat(listed.getStorageClass()).isNull();
        assertThat(fileIO.listStatus(path))
                .extracting(FileStatus::getStorageClass)
                .containsExactly((String) null);
        assertThat(fileIO.getFileStatus(path).getStorageClass()).isNull();
    }

    private static JindoHadoopFileStatus listedStatus(
            org.apache.hadoop.fs.Path path, boolean directory, String storageClass) {
        JindoHadoopFileStatus status = mock(JindoHadoopFileStatus.class);
        when(status.getPath()).thenReturn(path);
        when(status.isFile()).thenReturn(!directory);
        when(status.isDirectory()).thenReturn(directory);
        when(status.getStorageClassName()).thenReturn(storageClass);
        return status;
    }

    private static class TestingJindoFileIO extends JindoFileIO {

        private final JindoHadoopSystem fs;
        private final org.apache.hadoop.fs.Path hadoopPath;

        private TestingJindoFileIO(JindoHadoopSystem fs, org.apache.hadoop.fs.Path hadoopPath) {
            this.fs = fs;
            this.hadoopPath = hadoopPath;
        }

        @Override
        protected org.apache.hadoop.fs.Path path(Path path) {
            return hadoopPath;
        }

        @Override
        protected Pair<JindoHadoopSystem, String> getFileSystemPair(
                org.apache.hadoop.fs.Path path, boolean enableCache) {
            return Pair.of(fs, "dls");
        }
    }

    private static String sha256Hex(byte[] bytes) throws Exception {
        StringBuilder result = new StringBuilder();
        for (byte value : MessageDigest.getInstance("SHA-256").digest(bytes)) {
            result.append(String.format("%02x", value & 0xff));
        }
        return result.toString();
    }
}
