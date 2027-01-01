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
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.RemoteIterator;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.TwoPhaseOutputStream;
import org.apache.paimon.options.ConfigOption;
import org.apache.paimon.options.ConfigOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.rest.responses.GetTableTokenResponse;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.ThreadUtils;

import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Cache;
import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Caffeine;
import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Scheduler;
import org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableMap;
import org.apache.paimon.shade.guava30.com.google.common.collect.Maps;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.WeakHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.apache.paimon.options.CatalogOptions.FILE_IO_ALLOW_CACHE;
import static org.apache.paimon.rest.RESTApi.TOKEN_EXPIRATION_SAFE_TIME_MILLIS;
import static org.apache.paimon.rest.RESTCatalogOptions.DLF_OSS_ENDPOINT;
import static org.apache.paimon.rest.RESTCatalogOptions.IO_CACHE_ENABLED;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** A {@link FileIO} to support getting token from REST Server. */
public class RESTTokenFileIO implements FileIO {

    private static final long serialVersionUID = 2L;

    public static final ConfigOption<Boolean> DATA_TOKEN_ENABLED =
            ConfigOptions.key("data-token.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Whether to support data token provided by the REST server.");

    // Keyed by the cache scope of the catalog context, the table root path and the (possibly
    // transformed) token the FileIO is created from. FileIO.get chooses the loader by checking
    // access to the table path, so tables only share a FileIO with themselves.
    private static final Cache<FileIOCacheKey, FileIO> FILE_IO_CACHE =
            Caffeine.newBuilder()
                    .maximumSize(1000)
                    .expireAfterAccess(10, TimeUnit.HOURS)
                    .removalListener(
                            (ignored, value, cause) -> IOUtils.closeQuietly((FileIO) value))
                    .scheduler(
                            Scheduler.forScheduledExecutorService(
                                    Executors.newSingleThreadScheduledExecutor(
                                            ThreadUtils.newDaemonThreadFactory(
                                                    "rest-token-file-io-scheduler"))))
                    .build();

    // One FileIO cache scope per CatalogContext instance. A cached FileIO is created from the
    // context's options, Hadoop configuration and prefer/fallback loaders, which cannot all be
    // compared by value, so FileIOs are only shared within the context that created them.
    private static final Map<CatalogContext, String> FILE_IO_CACHE_SCOPES =
            Collections.synchronizedMap(new WeakHashMap<>());

    private static final Logger LOG = LoggerFactory.getLogger(RESTTokenFileIO.class);

    /** Sets the maximum number of cached FileIO instances. */
    public static void setFileIOCacheMaximumSize(long maximumSize) {
        checkArgument(maximumSize > 0, "Maximum cache size must be positive.");
        FILE_IO_CACHE
                .policy()
                .eviction()
                .orElseThrow(IllegalStateException::new)
                .setMaximum(maximumSize);
    }

    static long fileIOCacheMaximumSize() {
        return FILE_IO_CACHE
                .policy()
                .eviction()
                .orElseThrow(IllegalStateException::new)
                .getMaximum();
    }

    private final CatalogContext catalogContext;
    private final Identifier identifier;
    private final Path path;

    // Serialized, so deserialized copies on workers keep sharing FileIOs with each other.
    private final String fileIOCacheScope;

    // Api instance before serialization, it will become null after serialization, then we should
    // create RESTApi from catalogContext
    private transient volatile RESTApi apiInstance;

    // Token transformers discovered from catalogContext options; transient because transformed
    // tokens are serialized with RESTTokenFileIO and transformers are re-created lazily if a
    // worker ever needs to load or refresh the token.
    private transient volatile List<RESTTokenTransformer> tokenTransformers;

    // Job class loader for transformer discovery: the context class loader when this object is
    // created or deserialized. Engines may later load or refresh the token on threads whose context
    // class loader is Paimon's own (for example Flink async lookup), which cannot see job plugins.
    @Nullable private transient volatile ClassLoader jobClassLoader;

    // FileIO cache key for the current token, rebuilt only when the token changes.
    private transient volatile FileIOCacheKey fileIOCacheKey;

    // the latest token from REST Server, serializable in order to avoid loading token from the REST
    // Server again after serialization
    private volatile RESTToken token;

    public RESTTokenFileIO(
            CatalogContext catalogContext, RESTApi apiInstance, Identifier identifier, Path path) {
        this.catalogContext = catalogContext;
        this.apiInstance = apiInstance;
        this.identifier = identifier;
        this.path = path;
        this.fileIOCacheScope =
                FILE_IO_CACHE_SCOPES.computeIfAbsent(
                        catalogContext, context -> UUID.randomUUID().toString());
        this.jobClassLoader = Thread.currentThread().getContextClassLoader();
        this.tokenTransformers =
                RESTTokenTransformerFactory.createTokenTransformers(
                        catalogContext.options(), jobClassLoader);
    }

    private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
        in.defaultReadObject();
        jobClassLoader = Thread.currentThread().getContextClassLoader();
    }

    @Override
    public void configure(CatalogContext context) {
        throw new UnsupportedOperationException("RESTTokenFileIO does not support configuration.");
    }

    @Override
    public SeekableInputStream newInputStream(Path path) throws IOException {
        return fileIO().newInputStream(path);
    }

    @Override
    public PositionOutputStream newOutputStream(Path path, boolean overwrite) throws IOException {
        return fileIO().newOutputStream(path, overwrite);
    }

    @Override
    public TwoPhaseOutputStream newTwoPhaseOutputStream(Path path, boolean overwrite)
            throws IOException {
        return fileIO().newTwoPhaseOutputStream(path, overwrite);
    }

    @Override
    public FileStatus getFileStatus(Path path) throws IOException {
        return fileIO().getFileStatus(path);
    }

    @Override
    public FileStatus[] listStatus(Path path) throws IOException {
        return fileIO().listStatus(path);
    }

    @Override
    public RemoteIterator<FileStatus> listStatusIterative(Path path) throws IOException {
        return fileIO().listStatusIterative(path);
    }

    @Override
    public RemoteIterator<FileStatus> listFilesIterative(Path path, boolean recursive)
            throws IOException {
        // the interface default would hide the inner FileIO's iterative listing override
        return fileIO().listFilesIterative(path, recursive);
    }

    @Override
    public boolean exists(Path path) throws IOException {
        return fileIO().exists(path);
    }

    @Override
    public boolean delete(Path path, boolean recursive) throws IOException {
        return fileIO().delete(path, recursive);
    }

    @Override
    public boolean mkdirs(Path path) throws IOException {
        return fileIO().mkdirs(path);
    }

    @Override
    public boolean rename(Path src, Path dst) throws IOException {
        return fileIO().rename(src, dst);
    }

    @Override
    public void overwriteFileUtf8(Path path, String content) throws IOException {
        fileIO().overwriteFileUtf8(path, content);
    }

    @Override
    public void overwriteHintFile(Path path, String content) throws IOException {
        fileIO().overwriteHintFile(path, content);
    }

    @Override
    public boolean tryToWriteAtomic(Path path, String content) throws IOException {
        // the interface default (temp file + rename) would bypass the inner FileIO's atomic
        // override
        return fileIO().tryToWriteAtomic(path, content);
    }

    @Override
    public String createBlobPresignedUrl(
            Path tableRoot, BlobDescriptor descriptor, Duration validity) throws IOException {
        if (!path.equals(tableRoot)) {
            throw new IOException("Table root does not match RESTTokenFileIO bound table root.");
        }
        if (validity == null
                || validity.isZero()
                || validity.isNegative()
                || validity.getNano() != 0) {
            throw new IOException("Blob presigned URL validity must be positive whole seconds.");
        }
        final long validityMillis;
        try {
            validityMillis = validity.toMillis();
        } catch (ArithmeticException e) {
            throw new IOException("Blob presigned URL validity is too large.", e);
        }

        FileIOWithToken first = fileIOWithToken(validityMillis);
        String url = first.fileIO.createBlobPresignedUrl(tableRoot, descriptor, validity);
        if (hasRemainingLifetime(first.token, validityMillis)) {
            return url;
        }

        // The first call materialized the range. Refresh and sign the cached object again so the
        // returned URL has the requested lifetime.
        FileIOWithToken refreshed = fileIOWithToken(validityMillis);
        url = refreshed.fileIO.createBlobPresignedUrl(tableRoot, descriptor, validity);
        if (!hasRemainingLifetime(refreshed.token, validityMillis)) {
            throw new IOException(
                    "Requested presigned URL validity exceeds the remaining "
                            + "REST credential lifetime after refresh.");
        }
        return url;
    }

    @Override
    public boolean isObjectStore() {
        try {
            return fileIO().isObjectStore();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    public FileIO fileIO() throws IOException {
        return fileIOWithToken(0).fileIO;
    }

    private FileIOWithToken fileIOWithToken(long minimumValidityMillis) throws IOException {
        tryToRefreshToken(minimumValidityMillis);
        RESTToken currentToken = token;
        if (minimumValidityMillis > 0
                && !hasRemainingLifetime(currentToken, minimumValidityMillis)) {
            throw new IOException(
                    "Requested presigned URL validity exceeds the remaining "
                            + "REST credential lifetime after refresh.");
        }

        FileIOCacheKey cacheKey = fileIOCacheKey(currentToken);
        FileIO fileIO = FILE_IO_CACHE.getIfPresent(cacheKey);
        if (fileIO != null) {
            return new FileIOWithToken(fileIO, currentToken);
        }

        synchronized (FILE_IO_CACHE) {
            fileIO = FILE_IO_CACHE.getIfPresent(cacheKey);
            if (fileIO != null) {
                return new FileIOWithToken(fileIO, currentToken);
            }

            Options options = catalogContext.options();
            options = new Options(RESTUtil.merge(options.toMap(), currentToken.token()));
            options.set(FILE_IO_ALLOW_CACHE, false);
            CatalogContext context =
                    CatalogContext.create(
                            options,
                            catalogContext.hadoopConf(),
                            catalogContext.preferIO(),
                            catalogContext.fallbackIO());
            fileIO = FileIO.get(path, context);
            FILE_IO_CACHE.put(cacheKey, fileIO);
            return new FileIOWithToken(fileIO, currentToken);
        }
    }

    private FileIOCacheKey fileIOCacheKey(RESTToken currentToken) {
        FileIOCacheKey key = fileIOCacheKey;
        if (key == null || key.token != currentToken) {
            key = new FileIOCacheKey(fileIOCacheScope, path.toString(), currentToken);
            fileIOCacheKey = key;
        }
        return key;
    }

    private boolean hasRemainingLifetime(RESTToken signingToken, long minimumValidityMillis) {
        return signingToken == null
                || signingToken.expireAtMillis() - currentTimeMillis() >= minimumValidityMillis;
    }

    long currentTimeMillis() {
        return System.currentTimeMillis();
    }

    private void tryToRefreshToken() {
        tryToRefreshToken(0);
    }

    private void tryToRefreshToken(long minimumValidityMillis) {
        if (shouldRefresh(minimumValidityMillis)) {
            synchronized (this) {
                if (shouldRefresh(minimumValidityMillis)) {
                    refreshToken();
                }
            }
        }
    }

    private boolean shouldRefresh(long minimumValidityMillis) {
        RESTToken currentToken = token;
        return currentToken == null
                || currentToken.expireAtMillis() - currentTimeMillis()
                        < Math.max(TOKEN_EXPIRATION_SAFE_TIME_MILLIS, minimumValidityMillis);
    }

    private static final class FileIOCacheKey {

        // null only for instances serialized before cache scopes existed
        @Nullable private final String scope;
        private final String tablePath;
        private final RESTToken token;
        private final int hash;

        private FileIOCacheKey(@Nullable String scope, String tablePath, RESTToken token) {
            this.scope = scope;
            this.tablePath = tablePath;
            this.token = token;
            this.hash = Objects.hash(scope, tablePath, token);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof FileIOCacheKey)) {
                return false;
            }
            FileIOCacheKey that = (FileIOCacheKey) o;
            return hash == that.hash
                    && token.equals(that.token)
                    && Objects.equals(scope, that.scope)
                    && tablePath.equals(that.tablePath);
        }

        @Override
        public int hashCode() {
            return hash;
        }
    }

    private static class FileIOWithToken {

        private final FileIO fileIO;
        private final RESTToken token;

        private FileIOWithToken(FileIO fileIO, RESTToken token) {
            this.fileIO = fileIO;
            this.token = token;
        }
    }

    private void refreshToken() {
        LOG.info("begin refresh data token for identifier [{}]", identifier);
        if (apiInstance == null) {
            apiInstance = new RESTApi(catalogContext.options(), false);
        }
        Identifier tableIdentifier = identifier;
        if (identifier.isSystemTable()) {
            tableIdentifier =
                    new Identifier(
                            identifier.getDatabaseName(),
                            identifier.getTableName(),
                            identifier.getBranchName());
        }
        GetTableTokenResponse response = apiInstance.loadTableToken(tableIdentifier);
        LOG.info(
                "end refresh data token for identifier [{}] expiresAtMillis [{}]",
                identifier,
                response.getExpiresAtMillis());

        RESTToken loadedToken =
                new RESTToken(
                        mergeTokenWithCatalogOptions(response.getToken()),
                        response.getExpiresAtMillis());
        token = applyTokenTransformers(tableIdentifier, loadedToken);
    }

    private RESTToken applyTokenTransformers(Identifier tableIdentifier, RESTToken loadedToken) {
        // Plugins run with the job class loader as context class loader, so their own service
        // lookups see the job jars even when the token is loaded on an engine thread that switched
        // the context class loader to Paimon's own.
        return withJobClassLoader(
                () -> {
                    if (tokenTransformers == null) {
                        tokenTransformers =
                                RESTTokenTransformerFactory.createTokenTransformers(
                                        catalogContext.options(), jobClassLoader);
                    }
                    if (tokenTransformers.isEmpty()) {
                        return loadedToken;
                    }
                    Map<String, String> current = loadedToken.token();
                    for (RESTTokenTransformer transformer : tokenTransformers) {
                        current =
                                checkTransformedToken(
                                        transformer,
                                        transformer.transform(tableIdentifier, path, current));
                    }
                    // The expiration always comes from the REST server so a transformer cannot
                    // extend it.
                    return new RESTToken(current, loadedToken.expireAtMillis());
                });
    }

    private <T> T withJobClassLoader(Supplier<T> action) {
        ClassLoader loader = jobClassLoader;
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        if (loader == null || loader == previous) {
            return action.get();
        }
        thread.setContextClassLoader(loader);
        try {
            return action.get();
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    private static Map<String, String> checkTransformedToken(
            RESTTokenTransformer transformer, @Nullable Map<String, String> transformed) {
        if (transformed == null) {
            throw new IllegalStateException(
                    String.format(
                            "RESTTokenTransformer '%s' returned a null token.",
                            transformer.getClass().getName()));
        }
        for (Map.Entry<String, String> entry : transformed.entrySet()) {
            if (entry.getKey() == null || entry.getValue() == null) {
                // Never include the value, it may hold credentials.
                throw new IllegalStateException(
                        String.format(
                                "RESTTokenTransformer '%s' returned a null key or value "
                                        + "for key '%s'.",
                                transformer.getClass().getName(), entry.getKey()));
            }
        }
        return ImmutableMap.copyOf(transformed);
    }

    private Map<String, String> mergeTokenWithCatalogOptions(Map<String, String> token) {
        Map<String, String> newToken = Maps.newLinkedHashMap(token);
        Options catalogOptions = catalogContext.options();
        // DLF OSS endpoint should override the standard OSS endpoint.
        String dlfOssEndpoint = catalogOptions.get(DLF_OSS_ENDPOINT.key());
        if (dlfOssEndpoint != null && !dlfOssEndpoint.isEmpty()) {
            newToken.put("fs.oss.endpoint", dlfOssEndpoint);
        }
        if (catalogOptions.contains(IO_CACHE_ENABLED)) {
            newToken.put(
                    IO_CACHE_ENABLED.key(), String.valueOf(catalogOptions.get(IO_CACHE_ENABLED)));
        }
        return ImmutableMap.copyOf(newToken);
    }

    /**
     * Public interface to get valid token, this can be invoked by native engines to get the token
     * and use own File System.
     */
    public RESTToken validToken() {
        tryToRefreshToken();
        return token;
    }
}
