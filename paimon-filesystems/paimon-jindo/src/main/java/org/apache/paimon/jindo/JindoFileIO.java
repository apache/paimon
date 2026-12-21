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
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.HadoopOptionsProvider;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.TwoPhaseOutputStream;
import org.apache.paimon.options.ConfigOption;
import org.apache.paimon.options.ConfigOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.plugin.PluginLoader;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.SensitiveConfigUtils;
import org.apache.paimon.utils.StringUtils;

import com.aliyun.jindodata.common.JindoHadoopSystem;
import com.aliyun.jindodata.dls.JindoDlsFileSystem;
import com.aliyun.jindodata.oss.JindoOssFileSystem;
import com.aliyun.jindodata.oss.auth.SimpleCredentialsProvider;
import com.aliyun.jindodata.store.JindoMpuStore;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

import static org.apache.paimon.options.CatalogOptions.FILE_IO_ALLOW_CACHE;

/** Jindo {@link FileIO}. */
public class JindoFileIO extends HadoopCompliantFileIO implements HadoopOptionsProvider {

    private static final long serialVersionUID = 2L;

    private static final Logger LOG = LoggerFactory.getLogger(JindoFileIO.class);

    /**
     * In order to simplify, we make paimon oss configuration keys same with hadoop oss module. So,
     * we add all configuration key with prefix `fs.` in paimon conf to hadoop conf.
     *
     * <p>Not use fs.oss because this FileIO also access dlf/dls scheme.
     */
    private static final String[] CONFIG_PREFIXES = {"fs."};

    private static final String[] HADOOP_CONF_PREFIXES = {
        "fs.",
        "jindo.",
        "assume.role.",
        "aliyun.",
        "dlf.catalog.",
        "hadoop.security.credential.",
        "hadoop.security.credstore."
    };

    private static final String OSS_ENDPOINT = "fs.oss.endpoint";
    private static final String OSS_ACCESS_KEY_ID = "fs.oss.accessKeyId";
    private static final String OSS_ACCESS_KEY_SECRET = "fs.oss.accessKeySecret";
    private static final String OSS_SECURITY_TOKEN = "fs.oss.securityToken";
    private static final String OSS_SHOW_DIR_TIMESTAMP = "fs.oss.show-dir-timestamp";
    private static final String OSS_BATCH_DELETE_ENABLED = "fs.oss.batch-delete.enabled";

    private static final ConfigOption<Duration> IO_STATS_INTERVAL =
            ConfigOptions.key("jindo.io-stats.interval")
                    .durationType()
                    .defaultValue(Duration.ZERO)
                    .withDescription(
                            "Interval of logging Jindo stream and memory statistics while Jindo "
                                    + "streams are in use, e.g. 1 min. Stream counts cover the "
                                    + "class loader of paimon-jindo, which is the whole JVM unless "
                                    + "jobs bundle their own copy. The shortest interval set in "
                                    + "it is used. 0 (the default) disables it, and streams of "
                                    + "this FileIO are not counted.");

    private static final Map<String, String> CASE_SENSITIVE_KEYS =
            new HashMap<String, String>() {
                {
                    put(OSS_ACCESS_KEY_ID.toLowerCase(Locale.ROOT), OSS_ACCESS_KEY_ID);
                    put(OSS_ACCESS_KEY_SECRET.toLowerCase(Locale.ROOT), OSS_ACCESS_KEY_SECRET);
                    put(OSS_SECURITY_TOKEN.toLowerCase(Locale.ROOT), OSS_SECURITY_TOKEN);
                }
            };

    /**
     * Cache JindoOssFileSystem, at present, there is no good mechanism to ensure that the file
     * system will be shut down, so here the fs cache is used to avoid resource leakage.
     */
    private static final Map<CacheKey, Pair<JindoHadoopSystem, String>> CACHE =
            new ConcurrentHashMap<>();

    private Options hadoopOptions;
    private Options hadoopOptionsWithCache;
    private boolean allowCache = true;
    private boolean batchDeleteEnabled = true;
    private Duration ioStatsInterval = IO_STATS_INTERVAL.defaultValue();
    private transient BlobPresigner blobPresigner;
    private transient volatile BatchDeleter batchDeleter;

    public JindoFileIO() {}

    JindoFileIO(BlobPresigner blobPresigner) {
        this.blobPresigner = blobPresigner;
    }

    JindoFileIO(BatchDeleter batchDeleter) {
        this.batchDeleter = batchDeleter;
    }

    @Override
    public boolean isObjectStore() {
        return true;
    }

    @Override
    public void configure(CatalogContext context) {
        super.configure(context);
        allowCache = context.options().get(FILE_IO_ALLOW_CACHE);
        ioStatsInterval = context.options().get(IO_STATS_INTERVAL);
        hadoopOptions = new Options();
        // read all configuration with prefix 'CONFIG_PREFIXES'
        for (String key : context.options().keySet()) {
            for (String prefix : CONFIG_PREFIXES) {
                if (key.startsWith(prefix)) {
                    String value = context.options().get(key);
                    key = normalizeKey(key);
                    hadoopOptions.set(key, value);

                    LOG.debug(
                            "Adding config entry for {} as {} to Hadoop config",
                            key,
                            SensitiveConfigUtils.redactValue(key, hadoopOptions.get(key)));
                }
            }
        }
        // as in rest catalog use could define ak for table so we need first use ak.
        if (hadoopOptions.containsKey(OSS_ACCESS_KEY_ID)
                && hadoopOptions.containsKey(OSS_ACCESS_KEY_SECRET)) {
            LOG.info("Using Ak init Jindo.");
            // https://github.com/aliyun/alibabacloud-jindodata/blob/master/docs/user/4.x/4.6.x/4.6.1/oss/hadoop/jindosdk_ide_hadoop.md
            hadoopOptions.set("fs.oss.impl", "com.aliyun.jindodata.oss.JindoOssFileSystem");
            hadoopOptions.set("fs.AbstractFileSystem.oss.impl", "com.aliyun.jindodata.oss.OSS");

            // Misalignment can greatly affect performance, so the maximum buffer is set here
            hadoopOptions.set("fs.oss.read.position.buffer.size", "8388608");
            hadoopOptions.set("fs.oss.credentials.provider", SimpleCredentialsProvider.NAME);
        } else {
            LOG.info("Using hadoop conf init Jindo.");
            Configuration hadoopConf = context.hadoopConf();
            Set<String> explicitKeys = new HashSet<>(hadoopOptions.keySet());
            for (Map.Entry<String, String> entry : hadoopConf) {
                String rawKey = entry.getKey();
                if (!isJindoHadoopConfKey(rawKey)) {
                    continue;
                }
                String key = normalizeKey(rawKey);
                if (explicitKeys.contains(key)) {
                    continue;
                }
                if (!hadoopOptions.containsKey(key) || rawKey.equals(key)) {
                    String value = hadoopConf.get(rawKey);
                    if (value != null) {
                        hadoopOptions.set(key, value);
                    }
                }
            }
        }

        // Resolving a timestamp for every listed directory is expensive in Jindo.
        if (!hadoopOptions.containsKey(OSS_SHOW_DIR_TIMESTAMP)) {
            hadoopOptions.set(OSS_SHOW_DIR_TIMESTAMP, "false");
        }

        JindoUserAgent.apply(context.options(), hadoopOptions);
        batchDeleteEnabled = hadoopOptions.getBoolean(OSS_BATCH_DELETE_ENABLED, true);

        // another config when enable cache
        hadoopOptionsWithCache = new Options(hadoopOptions.toMap());
        hadoopOptionsWithCache.set("fs.xengine", "jindocache");
        if (!hadoopOptionsWithCache.containsKey("fs.jindocache.client.metrics.enable")) {
            // enable metrics report by default
            hadoopOptionsWithCache.set("fs.jindocache.client.metrics.enable", "true");
        }
        // Workaround: following configurations to avoid bug in some JindoSDK versions
        hadoopOptionsWithCache.set("fs.oss.read.profile.columnar.use-pread", "false");
        hadoopOptionsWithCache.set(
                "fs.jindocache.read.profile.columnar.readahead.pread.enable", "false");
    }

    /**
     * This method is used to initialize some thirdparty connector, such as Lance reader/writer.
     *
     * @param path file path
     * @param opType read/write/meta
     * @return
     */
    @Override
    public Options hadoopOptions(Path path, String opType) {
        boolean shouldCache = false;
        if (opType.equalsIgnoreCase("read")) {
            shouldCache = readCacheEnabled && shouldCache(path);
        } else if (opType.equalsIgnoreCase("write")) {
            shouldCache = writeCacheEnabled && shouldCache(path);
        } else if (opType.equalsIgnoreCase("meta")) {
            shouldCache = metaCacheEnabled && shouldCache(path);
        }
        if (shouldCache) {
            return hadoopOptionsWithCache;
        } else {
            return hadoopOptions;
        }
    }

    @Override
    public TwoPhaseOutputStream newTwoPhaseOutputStream(Path path, boolean overwrite)
            throws IOException {
        if (!overwrite && this.exists(path)) {
            throw new IOException("File " + path + " already exists.");
        }
        org.apache.hadoop.fs.Path hadoopPath = path(path);
        Pair<JindoHadoopSystem, String> pair = getFileSystemPair(hadoopPath, false);
        JindoHadoopSystem fs = pair.getKey();
        JindoMpuStore mpuStore = fs.getMpuStore(hadoopPath);
        if (mpuStore == null) {
            LOG.debug(
                    "Jindo multipart upload is unavailable for {}, falling back to rename commit.",
                    path);
            return super.newTwoPhaseOutputStream(path, overwrite);
        }
        return new JindoTwoPhaseOutputStream(
                new JindoMultiPartUpload(mpuStore, fs.getWorkingDirectory()),
                hadoopPath,
                path,
                ioStatsInterval());
    }

    @Override
    public boolean supportsBatchDelete(Path path) {
        if (!batchDeleteEnabled) {
            return false;
        }
        Pair<String, String> bucketAndKey = extractOssBucketAndKey(path);
        if (bucketAndKey == null) {
            return false;
        }
        return batchDeleter != null || hasBatchDeleteCredentials(bucketAndKey.getLeft());
    }

    @Override
    public void deleteFilesQuietly(List<Path> files) {
        if (!batchDeleteEnabled || files == null || files.isEmpty()) {
            super.deleteFilesQuietly(files);
            return;
        }

        Map<String, Pair<List<Path>, List<String>>> grouped = new LinkedHashMap<>();
        List<Path> fallback = new ArrayList<>();
        for (Path file : files) {
            Pair<String, String> bucketAndKey = extractOssBucketAndKey(file);
            if (bucketAndKey == null) {
                fallback.add(file);
                continue;
            }
            Pair<List<Path>, List<String>> bucketGroup =
                    grouped.computeIfAbsent(
                            bucketAndKey.getLeft(),
                            k -> Pair.of(new ArrayList<>(), new ArrayList<>()));
            bucketGroup.getLeft().add(file);
            bucketGroup.getRight().add(bucketAndKey.getRight());
        }

        for (Map.Entry<String, Pair<List<Path>, List<String>>> entry : grouped.entrySet()) {
            String bucket = entry.getKey();
            List<Path> bucketPaths = entry.getValue().getLeft();
            List<String> bucketKeys = entry.getValue().getRight();
            if ((batchDeleter == null && !hasBatchDeleteCredentials(bucket))
                    || !isStandardOssObjectStore(bucketPaths.get(0))) {
                fallback.addAll(bucketPaths);
                continue;
            }
            try {
                BatchDeleter deleter = batchDeleter();
                Thread thread = Thread.currentThread();
                ClassLoader previous = thread.getContextClassLoader();
                try {
                    thread.setContextClassLoader(deleter.getClass().getClassLoader());
                    fallback.addAll(deleter.deleteObjects(bucket, bucketPaths, bucketKeys));
                } finally {
                    thread.setContextClassLoader(previous);
                }
            } catch (Exception e) {
                LOG.warn(
                        "Failed to batch delete {} files in bucket {}, falling back to single delete.",
                        bucketPaths.size(),
                        bucket,
                        e);
                fallback.addAll(bucketPaths);
            }
        }

        for (Path path : fallback) {
            deleteQuietly(path);
        }
    }

    boolean isStandardOssObjectStore(Path path) {
        try {
            Pair<JindoHadoopSystem, String> pair = getFileSystemPair(path(path), false);
            return "jobj".equalsIgnoreCase(pair.getValue());
        } catch (Exception e) {
            LOG.debug(
                    "Failed to determine Jindo sysType for {}, falling back to single delete.",
                    path,
                    e);
            return false;
        }
    }

    private boolean hasBatchDeleteCredentials(String bucket) {
        if (hadoopOptions == null) {
            return false;
        }
        String accessKeyId = hadoopOptions.get(OSS_ACCESS_KEY_ID);
        String accessKeySecret = hadoopOptions.get(OSS_ACCESS_KEY_SECRET);
        if (StringUtils.isNullOrWhitespaceOnly(accessKeyId)
                || StringUtils.isNullOrWhitespaceOnly(accessKeySecret)) {
            return false;
        }
        String bucketEndpoint = hadoopOptions.get("fs.oss.bucket." + bucket + ".endpoint");
        String endpoint =
                !StringUtils.isNullOrWhitespaceOnly(bucketEndpoint)
                        ? bucketEndpoint
                        : hadoopOptions.get(OSS_ENDPOINT);
        return !StringUtils.isNullOrWhitespaceOnly(endpoint);
    }

    @Nullable
    static Pair<String, String> extractOssBucketAndKey(@Nullable Path path) {
        if (path == null) {
            return null;
        }
        URI uri = path.toUri();
        if (!"oss".equalsIgnoreCase(uri.getScheme())) {
            return null;
        }
        String bucket = uri.getHost();
        if (StringUtils.isNullOrWhitespaceOnly(bucket)) {
            String authority = uri.getAuthority();
            if (StringUtils.isNullOrWhitespaceOnly(authority)) {
                return null;
            }
            int at = authority.lastIndexOf('@');
            String hostPort = at >= 0 ? authority.substring(at + 1) : authority;
            int colon = hostPort.indexOf(':');
            bucket = colon >= 0 ? hostPort.substring(0, colon) : hostPort;
        }
        if (StringUtils.isNullOrWhitespaceOnly(bucket)) {
            return null;
        }
        String rawPath = uri.getPath();
        if (rawPath == null || rawPath.isEmpty()) {
            return null;
        }
        String key = rawPath.startsWith("/") ? rawPath.substring(1) : rawPath;
        if (key.isEmpty() || key.endsWith("/")) {
            return null;
        }
        return Pair.of(bucket, key);
    }

    private synchronized BatchDeleter batchDeleter() {
        if (batchDeleter == null) {
            PluginLoader loader = BlobPlugin.getLoader();
            Thread thread = Thread.currentThread();
            ClassLoader previous = thread.getContextClassLoader();
            try {
                thread.setContextClassLoader(loader.submoduleClassLoader());
                BatchDeleter deleter =
                        loader.newInstance("org.apache.paimon.jindo.JindoBatchDeleter");
                deleter.configure(hadoopOptions);
                batchDeleter = deleter;
            } finally {
                thread.setContextClassLoader(previous);
            }
        }
        return batchDeleter;
    }

    @Override
    public String createBlobPresignedUrl(
            Path tableRoot, BlobDescriptor descriptor, Duration validity) throws IOException {
        BlobPresigner presigner = blobPresigner();
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        try {
            thread.setContextClassLoader(presigner.getClass().getClassLoader());
            return presigner.create(tableRoot, descriptor, validity);
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    private synchronized BlobPresigner blobPresigner() {
        if (blobPresigner == null) {
            PluginLoader loader = BlobPlugin.getLoader();
            Thread thread = Thread.currentThread();
            ClassLoader previous = thread.getContextClassLoader();
            try {
                thread.setContextClassLoader(loader.submoduleClassLoader());
                BlobPresigner presigner =
                        loader.newInstance("org.apache.paimon.jindo.JindoBlobPresigner");
                presigner.configure(hadoopOptions);
                blobPresigner = presigner;
            } finally {
                thread.setContextClassLoader(previous);
            }
        }
        return blobPresigner;
    }

    private static class BlobPlugin {

        private static PluginLoader loader;

        private static synchronized PluginLoader getLoader() {
            if (loader == null) {
                loader = new PluginLoader("paimon-plugin-jindo-oss");
            }
            return loader;
        }
    }

    @Override
    protected Pair<JindoHadoopSystem, String> createFileSystem(
            org.apache.hadoop.fs.Path path, boolean enableCache) {
        final String scheme = path.toUri().getScheme();
        final String authority = path.toUri().getAuthority();
        Options options = enableCache ? hadoopOptionsWithCache : hadoopOptions;
        Supplier<Pair<JindoHadoopSystem, String>> supplier =
                () -> {
                    Configuration hadoopConf = new Configuration(false);
                    options.toMap().forEach(hadoopConf::set);
                    URI fsUri = path.toUri();
                    if (scheme == null && authority == null) {
                        fsUri = FileSystem.getDefaultUri(hadoopConf);
                    } else if (scheme != null && authority == null) {
                        URI defaultUri = FileSystem.getDefaultUri(hadoopConf);
                        if (scheme.equals(defaultUri.getScheme())
                                && defaultUri.getAuthority() != null) {
                            fsUri = defaultUri;
                        }
                    }

                    JindoHadoopSystem fs;
                    if ("oss".equals(scheme)) {
                        fs = new JindoOssFileSystem();
                    } else if ("dls".equals(scheme)) {
                        fs = new JindoDlsFileSystem();
                    } else {
                        throw new RuntimeException(
                                "Unsupported scheme for Jindo FileSystem: " + scheme);
                    }

                    try {
                        fs.initialize(fsUri, hadoopConf);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                    return Pair.of(fs, fs.getSysType(path).getSysType());
                };

        if (allowCache) {
            Pair<JindoHadoopSystem, String> pair =
                    CACHE.computeIfAbsent(
                            new CacheKey(options, scheme, authority), key -> supplier.get());
            // cached file systems are never closed, so the reporter may call into them
            JindoIOStats.registerNativeMetrics(pair.getKey(), path);
            return pair;
        } else {
            return supplier.get();
        }
    }

    @Nullable
    @Override
    protected Duration ioStatsInterval() {
        // FileIOs deserialized from older versions have no interval
        return ioStatsInterval;
    }

    @Override
    public synchronized void close() {
        if (blobPresigner != null) {
            Thread thread = Thread.currentThread();
            ClassLoader previous = thread.getContextClassLoader();
            try {
                thread.setContextClassLoader(blobPresigner.getClass().getClassLoader());
                blobPresigner.close();
                blobPresigner = null;
            } finally {
                thread.setContextClassLoader(previous);
            }
        }
        if (batchDeleter != null) {
            Thread thread = Thread.currentThread();
            ClassLoader previous = thread.getContextClassLoader();
            try {
                thread.setContextClassLoader(batchDeleter.getClass().getClassLoader());
                batchDeleter.close();
                batchDeleter = null;
            } finally {
                thread.setContextClassLoader(previous);
            }
        }
        if (!allowCache && fsMap != null) {
            fsMap.values().stream().map(Pair::getKey).forEach(IOUtils::closeQuietly);
            fsMap.clear();
        }
    }

    /** Contract shared with the isolated OSS implementation. */
    public interface BlobPresigner extends AutoCloseable {

        void configure(Options options);

        String create(Path tableRoot, BlobDescriptor descriptor, Duration validity)
                throws IOException;

        @Override
        void close();
    }

    /** Contract shared with the isolated OSS batch-delete implementation. */
    public interface BatchDeleter extends AutoCloseable {

        void configure(Options options);

        List<Path> deleteObjects(String bucket, List<Path> paths, List<String> keys);

        @Override
        void close();
    }

    private static String normalizeKey(String key) {
        String lowerKey = key.toLowerCase(Locale.ROOT);
        return CASE_SENSITIVE_KEYS.getOrDefault(lowerKey, key);
    }

    private static boolean isJindoHadoopConfKey(String key) {
        for (String prefix : HADOOP_CONF_PREFIXES) {
            if (key.startsWith(prefix)) {
                return true;
            }
        }
        return false;
    }

    static class CacheKey {

        private final Options options;
        private final String scheme;
        private final String authority;

        CacheKey(Options options, String scheme, String authority) {
            this.options = options;
            this.scheme = scheme;
            this.authority = authority;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            CacheKey cacheKey = (CacheKey) o;
            return Objects.equals(options, cacheKey.options)
                    && Objects.equals(scheme, cacheKey.scheme)
                    && Objects.equals(authority, cacheKey.authority);
        }

        @Override
        public int hashCode() {
            return Objects.hash(options, scheme, authority);
        }
    }
}
