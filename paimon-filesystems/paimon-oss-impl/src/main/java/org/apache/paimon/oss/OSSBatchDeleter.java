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

package org.apache.paimon.oss;

import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.StringUtils;

import com.aliyun.oss.OSSClient;
import com.aliyun.oss.model.DeleteObjectsRequest;
import com.aliyun.oss.model.DeleteObjectsResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.UnsupportedEncodingException;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Semaphore;

/**
 * Deletes standard OSS objects in batches via native {@code DeleteMultipleObjects} ({@link
 * OSSClient#deleteObjects(DeleteObjectsRequest)}), bypassing Hadoop/Jindo per-file metadata checks
 * and POSIX directory-marker writes.
 */
public final class OSSBatchDeleter {

    private static final Logger LOG = LoggerFactory.getLogger(OSSBatchDeleter.class);

    /** OSS protocol limit for a single DeleteMultipleObjects request. */
    public static final int MAX_KEYS_PER_REQUEST = 1000;

    public static final int DEFAULT_MAX_CONCURRENCY = 16;

    public static final String OSS_BATCH_DELETE_ENABLED = "fs.oss.batch-delete.enabled";
    public static final String OSS_BATCH_DELETE_SIZE = "fs.oss.batch-delete.size";
    public static final String OSS_BATCH_DELETE_MAX_CONCURRENCY =
            "fs.oss.batch-delete.max-concurrency";

    private OSSBatchDeleter() {}

    public static boolean isBatchDeleteEnabled(Options options) {
        return options == null || options.getBoolean(OSS_BATCH_DELETE_ENABLED, true);
    }

    public static int resolveBatchSize(Options options) {
        if (options == null || !options.containsKey(OSS_BATCH_DELETE_SIZE)) {
            return MAX_KEYS_PER_REQUEST;
        }
        try {
            int configured = Integer.parseInt(options.get(OSS_BATCH_DELETE_SIZE).trim());
            if (configured <= 0) {
                LOG.warn(
                        "Invalid {}={}, falling back to default {}.",
                        OSS_BATCH_DELETE_SIZE,
                        configured,
                        MAX_KEYS_PER_REQUEST);
                return MAX_KEYS_PER_REQUEST;
            }
            return Math.min(configured, MAX_KEYS_PER_REQUEST);
        } catch (NumberFormatException e) {
            LOG.warn(
                    "Invalid {}='{}', falling back to default {}.",
                    OSS_BATCH_DELETE_SIZE,
                    options.get(OSS_BATCH_DELETE_SIZE),
                    MAX_KEYS_PER_REQUEST);
            return MAX_KEYS_PER_REQUEST;
        }
    }

    public static int resolveMaxConcurrency(Options options) {
        if (options == null || !options.containsKey(OSS_BATCH_DELETE_MAX_CONCURRENCY)) {
            return DEFAULT_MAX_CONCURRENCY;
        }
        try {
            int configured = Integer.parseInt(options.get(OSS_BATCH_DELETE_MAX_CONCURRENCY).trim());
            if (configured <= 0) {
                LOG.warn(
                        "Invalid {}={}, falling back to default {}.",
                        OSS_BATCH_DELETE_MAX_CONCURRENCY,
                        configured,
                        DEFAULT_MAX_CONCURRENCY);
                return DEFAULT_MAX_CONCURRENCY;
            }
            return configured;
        } catch (NumberFormatException e) {
            LOG.warn(
                    "Invalid {}='{}', falling back to default {}.",
                    OSS_BATCH_DELETE_MAX_CONCURRENCY,
                    options.get(OSS_BATCH_DELETE_MAX_CONCURRENCY),
                    DEFAULT_MAX_CONCURRENCY);
            return DEFAULT_MAX_CONCURRENCY;
        }
    }

    /**
     * Extract {@code (bucket, objectKey)} from a standard {@code oss://} object file path. Returns
     * {@code null} for non-OSS paths, blank buckets/keys, or directory-like trailing-slash paths so
     * callers can safely fall back to single-path deletion.
     */
    @Nullable
    public static Pair<String, String> extractBucketAndKey(@Nullable Path path) {
        if (path == null) {
            return null;
        }
        URI uri = path.toUri();
        if (!"oss".equalsIgnoreCase(uri.getScheme())) {
            return null;
        }
        String bucket = extractBucket(uri);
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

    @Nullable
    private static String extractBucket(URI uri) {
        String host = uri.getHost();
        if (!StringUtils.isNullOrWhitespaceOnly(host)) {
            return host;
        }
        String authority = uri.getAuthority();
        if (StringUtils.isNullOrWhitespaceOnly(authority)) {
            return null;
        }
        int at = authority.lastIndexOf('@');
        String hostPort = at >= 0 ? authority.substring(at + 1) : authority;
        int colon = hostPort.indexOf(':');
        return colon >= 0 ? hostPort.substring(0, colon) : hostPort;
    }

    /**
     * Delete the given OSS object keys in batches of up to {@code batchSize} (capped at 1000).
     *
     * @return the subset of {@code paths} that failed to delete and should fall back to single-file
     *     deletion; empty if all keys succeeded.
     */
    public static List<Path> deleteObjects(
            OSSClient client,
            String bucket,
            List<Path> paths,
            List<String> keys,
            int batchSize,
            @Nullable Semaphore concurrencyLimiter) {
        if (paths.isEmpty()) {
            return Collections.emptyList();
        }
        if (paths.size() != keys.size()) {
            throw new IllegalArgumentException(
                    "paths size (" + paths.size() + ") != keys size (" + keys.size() + ")");
        }

        int effectiveBatchSize = Math.max(1, Math.min(batchSize, MAX_KEYS_PER_REQUEST));
        List<Path> failed = new ArrayList<>();
        for (int start = 0; start < keys.size(); start += effectiveBatchSize) {
            int end = Math.min(start + effectiveBatchSize, keys.size());
            List<Path> batchPaths = paths.subList(start, end);
            List<String> batchKeys = keys.subList(start, end);

            boolean acquired = false;
            if (concurrencyLimiter != null) {
                try {
                    concurrencyLimiter.acquire();
                    acquired = true;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    LOG.warn(
                            "Interrupted while waiting for OSS batch delete permit on bucket {}.",
                            bucket,
                            e);
                    failed.addAll(paths.subList(start, paths.size()));
                    break;
                }
            }

            try {
                DeleteObjectsRequest request =
                        new DeleteObjectsRequest(bucket)
                                .withKeys(new ArrayList<>(batchKeys))
                                .withQuiet(true)
                                .withEncodingType("url");
                DeleteObjectsResult result = client.deleteObjects(request);
                if (result != null
                        && result.getDeletedObjects() != null
                        && !result.getDeletedObjects().isEmpty()) {
                    collectFailedPaths(bucket, batchPaths, batchKeys, result, failed);
                }
            } catch (Exception e) {
                LOG.warn(
                        "OSS DeleteMultipleObjects failed on bucket {} for {} keys, falling back to single delete.",
                        bucket,
                        batchKeys.size(),
                        e);
                failed.addAll(batchPaths);
            } finally {
                if (acquired) {
                    concurrencyLimiter.release();
                }
            }
        }
        return failed;
    }

    private static void collectFailedPaths(
            String bucket,
            List<Path> batchPaths,
            List<String> batchKeys,
            DeleteObjectsResult result,
            List<Path> failed) {
        // In quiet mode, OSS returns only keys that failed to delete.
        boolean urlEncoded = "url".equalsIgnoreCase(result.getEncodingType());
        Map<String, List<Path>> pathsByKey = new HashMap<>(batchKeys.size());
        for (int i = 0; i < batchKeys.size(); i++) {
            pathsByKey
                    .computeIfAbsent(batchKeys.get(i), k -> new ArrayList<>())
                    .add(batchPaths.get(i));
        }
        int matchedCount = 0;
        for (String failedKey : result.getDeletedObjects()) {
            String decoded = urlEncoded ? urlDecode(failedKey) : failedKey;
            List<Path> matched = pathsByKey.get(decoded);
            if (matched == null && urlEncoded) {
                matched = pathsByKey.get(failedKey);
            }
            if (matched != null) {
                failed.addAll(matched);
                matchedCount++;
            }
        }
        if (matchedCount < result.getDeletedObjects().size()) {
            // Unexpected response encoding: fall back for the whole batch to avoid skipping files.
            failed.addAll(batchPaths);
        }
        LOG.warn(
                "OSS DeleteMultipleObjects partially failed on bucket {}: {}/{} keys failed.",
                bucket,
                result.getDeletedObjects().size(),
                batchKeys.size());
    }

    private static String urlDecode(String value) {
        try {
            return URLDecoder.decode(value, StandardCharsets.UTF_8.name());
        } catch (UnsupportedEncodingException | IllegalArgumentException e) {
            return value;
        }
    }
}
