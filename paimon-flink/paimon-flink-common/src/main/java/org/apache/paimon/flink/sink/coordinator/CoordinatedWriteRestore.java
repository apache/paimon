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

package org.apache.paimon.flink.sink.coordinator;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.operation.RestoreFiles;
import org.apache.paimon.operation.WriteRestore;
import org.apache.paimon.options.Options;
import org.apache.paimon.utils.ArrayUtils;
import org.apache.paimon.utils.ByteArrayKey;
import org.apache.paimon.utils.InstantiationUtil;

import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Cache;
import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Caffeine;

import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.jobgraph.tasks.TaskOperatorEventGateway;
import org.apache.flink.runtime.operators.coordination.CoordinationRequest;
import org.apache.flink.util.SerializedValue;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import static org.apache.paimon.flink.FlinkConnectorOptions.SINK_WRITER_COORDINATOR_TASK_CACHE_MEMORY;
import static org.apache.paimon.utils.InstantiationUtil.serializeObject;
import static org.apache.paimon.utils.Preconditions.checkState;
import static org.apache.paimon.utils.SerializationUtils.serializeBinaryRow;

/** Restores files from the writer coordinator, optionally reusing snapshot-validated responses. */
public class CoordinatedWriteRestore implements WriteRestore {

    private final TaskOperatorEventGateway gateway;
    private final OperatorID operatorID;

    // Scoped to this operator instance. The serialized request includes the partition, bucket and
    // all scan flags. Keep bytes so callers always receive independent, mutable restore results.
    @Nullable private final Cache<ByteArrayKey, CachedResponse> cache;

    public CoordinatedWriteRestore(TaskOperatorEventGateway gateway, OperatorID operatorID) {
        this(gateway, operatorID, new Options());
    }

    public CoordinatedWriteRestore(
            TaskOperatorEventGateway gateway, OperatorID operatorID, Options options) {
        this.gateway = gateway;
        this.operatorID = operatorID;
        long limit = options.get(SINK_WRITER_COORDINATOR_TASK_CACHE_MEMORY).getBytes();
        this.cache =
                limit == 0
                        ? null
                        : Caffeine.newBuilder()
                                .maximumWeight(limit)
                                .weigher(
                                        (ByteArrayKey key, CachedResponse value) ->
                                                Math.addExact(
                                                        key.bytes().length, value.content.length))
                                .executor(Runnable::run)
                                .build();
    }

    @Override
    public long latestCommittedIdentifier(String user) {
        LatestIdentifierRequest request = new LatestIdentifierRequest(user);
        try {
            SerializedValue<CoordinationRequest> serializedRequest = new SerializedValue<>(request);
            LatestIdentifierResponse response =
                    CoordinationResponseUtils.unwrap(
                            gateway.sendRequestToCoordinator(operatorID, serializedRequest).get());
            return response.latestIdentifier();
        } catch (IOException | ExecutionException | InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public RestoreFiles restoreFiles(
            BinaryRow partition,
            int bucket,
            boolean scanDynamicBucketIndex,
            boolean scanDeleteVectorsIndex,
            boolean scanVectorIndexPayloads) {
        return restoreFiles(
                partition,
                bucket,
                scanDynamicBucketIndex,
                scanDeleteVectorsIndex,
                scanVectorIndexPayloads,
                true);
    }

    @Override
    public RestoreFiles restoreFiles(
            BinaryRow partition,
            int bucket,
            boolean scanDynamicBucketIndex,
            boolean scanDeleteVectorsIndex,
            boolean scanVectorIndexPayloads,
            boolean scanDataFileMetas) {
        ScanCoordinationRequest coordinationRequest =
                new ScanCoordinationRequest(
                        serializeBinaryRow(partition),
                        bucket,
                        scanDynamicBucketIndex,
                        scanDeleteVectorsIndex,
                        scanVectorIndexPayloads,
                        scanDataFileMetas);
        try {
            byte[] requestContent = serializeObject(coordinationRequest);
            ByteArrayKey key = cache == null ? null : new ByteArrayKey(requestContent);
            CachedResponse cached = cache == null ? null : cache.getIfPresent(key);
            byte[] responseContent = fetch(requestContent, cached);
            ScanCoordinationResponse response =
                    InstantiationUtil.deserializeObject(
                            responseContent, getClass().getClassLoader());
            RestoreFiles restored =
                    new RestoreFiles(
                            response.snapshot(),
                            response.totalBuckets(),
                            response.extractDataFiles(),
                            response.extractDynamicBucketIndex(),
                            response.extractDeletionVectorsIndex(),
                            response.extractVectorIndexPayloads());
            if (cache != null && (cached == null || responseContent != cached.content)) {
                String uuid = response.snapshot() == null ? null : response.snapshot().uuid();
                if (uuid != null) {
                    cache.put(key, new CachedResponse(uuid, responseContent));
                }
            }
            return restored;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        } catch (IOException | ExecutionException | ClassNotFoundException e) {
            throw new RuntimeException(e);
        }
    }

    private byte[] fetch(byte[] requestContent, @Nullable CachedResponse cached)
            throws IOException, ExecutionException, InterruptedException {
        Integer nextPageToken = null;
        List<byte[]> result = new ArrayList<>();
        String uuid = UUID.randomUUID().toString();

        do {
            PagedCoordinationRequest request =
                    new PagedCoordinationRequest(
                            requestContent,
                            uuid,
                            nextPageToken,
                            nextPageToken == null && cached != null ? cached.snapshotUuid : null);
            SerializedValue<CoordinationRequest> serializedRequest = new SerializedValue<>(request);
            PagedCoordinationResponse response =
                    CoordinationResponseUtils.unwrap(
                            gateway.sendRequestToCoordinator(operatorID, serializedRequest).get());
            if (response.isNotModified()) {
                checkState(
                        cached != null && nextPageToken == null,
                        "Unexpected cache confirmation from writer coordinator.");
                return cached.content;
            }
            result.add(response.content());
            nextPageToken = response.nextPageToken();
        } while (nextPageToken != null);

        return ArrayUtils.mergeByteArrays(result);
    }

    private static final class CachedResponse {

        private final String snapshotUuid;
        private final byte[] content;

        private CachedResponse(String snapshotUuid, byte[] content) {
            this.snapshotUuid = snapshotUuid;
            this.content = content;
        }
    }
}
