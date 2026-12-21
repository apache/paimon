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

import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;
import org.apache.paimon.oss.OSSBatchDeleter;
import org.apache.paimon.oss.OSSRetryStrategy;
import org.apache.paimon.utils.StringUtils;

import com.aliyun.oss.ClientBuilderConfiguration;
import com.aliyun.oss.OSSClient;
import com.aliyun.oss.OSSClientBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;

/** OSS native batch-delete implementation loaded from the private plugin directory. */
public class JindoBatchDeleter implements JindoFileIO.BatchDeleter {

    private static final Logger LOG = LoggerFactory.getLogger(JindoBatchDeleter.class);

    private static final String OSS_ENDPOINT = "fs.oss.endpoint";
    private static final String OSS_ACCESS_KEY_ID = "fs.oss.accessKeyId";
    private static final String OSS_ACCESS_KEY_SECRET = "fs.oss.accessKeySecret";
    private static final String OSS_SECURITY_TOKEN = "fs.oss.securityToken";
    private static final String OSS_REGION = "fs.oss.region";
    private static final String OSS_SECOND_LEVEL_DOMAIN_ENABLED = "fs.oss.sld.enabled";
    private static final String OSS_CNAME_ENABLED = "fs.oss.cname.enabled";
    private static final String OSS_ENHANCED_RETRY_ENABLED = "fs.oss.enhanced-retry.enabled";

    private Options options;
    private int batchSize = OSSBatchDeleter.MAX_KEYS_PER_REQUEST;
    private int maxConcurrency = OSSBatchDeleter.DEFAULT_MAX_CONCURRENCY;
    private Semaphore concurrencyLimiter;
    private final Map<String, OSSClient> clients = new ConcurrentHashMap<>();
    private final OSSClient fixedClient;

    public JindoBatchDeleter() {
        this.fixedClient = null;
    }

    JindoBatchDeleter(OSSClient client, int batchSize, int maxConcurrency) {
        this.fixedClient = client;
        this.batchSize = batchSize;
        this.maxConcurrency = maxConcurrency;
        this.concurrencyLimiter = new Semaphore(Math.max(1, maxConcurrency));
    }

    @Override
    public void configure(Options options) {
        this.options = options;
        this.batchSize = OSSBatchDeleter.resolveBatchSize(options);
        this.maxConcurrency = OSSBatchDeleter.resolveMaxConcurrency(options);
        this.concurrencyLimiter = new Semaphore(this.maxConcurrency);
    }

    @Override
    public List<Path> deleteObjects(String bucket, List<Path> paths, List<String> keys) {
        OSSClient client = fixedClient != null ? fixedClient : clientForBucket(bucket);
        if (client == null) {
            return new ArrayList<>(paths);
        }
        return OSSBatchDeleter.deleteObjects(
                client, bucket, paths, keys, batchSize, concurrencyLimiter);
    }

    @Override
    public void close() {
        for (OSSClient client : clients.values()) {
            try {
                client.shutdown();
            } catch (Exception e) {
                LOG.warn("Failed to shut down OSS batch delete client.", e);
            }
        }
        clients.clear();
        if (fixedClient != null) {
            try {
                fixedClient.shutdown();
            } catch (Exception e) {
                LOG.warn("Failed to shut down OSS batch delete client.", e);
            }
        }
    }

    private OSSClient clientForBucket(String bucket) {
        if (options == null) {
            return null;
        }
        String endpoint = resolveEndpoint(options, bucket);
        if (StringUtils.isNullOrWhitespaceOnly(endpoint)) {
            return null;
        }
        return clients.computeIfAbsent(
                endpoint, ep -> createDeleteClient(options, ep, maxConcurrency));
    }

    static String resolveEndpoint(Options options, String bucket) {
        if (options == null) {
            return null;
        }
        String bucketEndpoint = options.get("fs.oss.bucket." + bucket + ".endpoint");
        if (!StringUtils.isNullOrWhitespaceOnly(bucketEndpoint)) {
            return bucketEndpoint.trim();
        }
        String endpoint = options.get(OSS_ENDPOINT);
        return StringUtils.isNullOrWhitespaceOnly(endpoint) ? null : endpoint.trim();
    }

    static OSSClient createDeleteClient(Options options, String endpoint, int maxConcurrency) {
        String normalizedEndpoint = endpoint.contains("://") ? endpoint : "https://" + endpoint;
        ClientBuilderConfiguration config = new ClientBuilderConfiguration();
        if (options.getBoolean(OSS_ENHANCED_RETRY_ENABLED, true)) {
            config.setRetryStrategy(new OSSRetryStrategy());
        }
        if (options.getBoolean(OSS_SECOND_LEVEL_DOMAIN_ENABLED, false)) {
            config.setSLDEnabled(true);
        }
        if (!options.getBoolean(OSS_CNAME_ENABLED, true)) {
            config.setSupportCname(false);
        }
        config.setMaxConnections(
                Math.max(config.getMaxConnections(), Math.max(1, maxConcurrency) * 2));

        String accessKeyId = options.get(OSS_ACCESS_KEY_ID);
        String accessKeySecret = options.get(OSS_ACCESS_KEY_SECRET);
        String securityToken = options.get(OSS_SECURITY_TOKEN);
        OSSClientBuilder builder = new OSSClientBuilder();
        OSSClient client =
                (OSSClient)
                        (StringUtils.isNullOrWhitespaceOnly(securityToken)
                                ? builder.build(
                                        normalizedEndpoint, accessKeyId, accessKeySecret, config)
                                : builder.build(
                                        normalizedEndpoint,
                                        accessKeyId,
                                        accessKeySecret,
                                        securityToken,
                                        config));
        String region = options.get(OSS_REGION);
        if (!StringUtils.isNullOrWhitespaceOnly(region)) {
            client.setRegion(region);
        }
        return client;
    }
}
