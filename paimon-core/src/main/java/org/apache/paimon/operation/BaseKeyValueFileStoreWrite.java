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

package org.apache.paimon.operation;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValue;
import org.apache.paimon.casting.CastExecutor;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.BucketedDvMaintainer;
import org.apache.paimon.index.DynamicBucketIndexMaintainer;
import org.apache.paimon.index.pk.BucketedPrimaryKeyIndexMaintainer;
import org.apache.paimon.schema.SchemaEvolutionUtil;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.SnapshotManager;

import javax.annotation.Nullable;

import java.util.function.UnaryOperator;

/** Common input handling for merge-tree and postpone-bucket writers. */
public abstract class BaseKeyValueFileStoreWrite extends MemoryFileStoreWrite<KeyValue> {

    protected final RowType valueType;
    @Nullable private UnaryOperator<KeyValue> inputProjection;

    protected BaseKeyValueFileStoreWrite(
            SnapshotManager snapshotManager,
            FileStoreScan scan,
            CoreOptions options,
            RowType partitionType,
            RowType valueType,
            @Nullable DynamicBucketIndexMaintainer.Factory dbMaintainerFactory,
            @Nullable BucketedDvMaintainer.Factory dvMaintainerFactory,
            @Nullable BucketedPrimaryKeyIndexMaintainer.Factory primaryKeyIndexMaintainerFactory,
            Identifier tableIdentifier) {
        super(
                snapshotManager,
                scan,
                options,
                partitionType,
                dbMaintainerFactory,
                dvMaintainerFactory,
                primaryKeyIndexMaintainerFactory,
                tableIdentifier);
        this.valueType = valueType;
    }

    /**
     * The caller supplies values in the scan schema. Project only incoming records by field ID.
     * Compaction already reads existing files in the writer's schema.
     */
    public final BaseKeyValueFileStoreWrite withInputValueType(RowType inputType) {
        if (valueType.equals(inputType)) {
            inputProjection = null;
            return this;
        }
        CastExecutor<InternalRow, InternalRow> cast =
                SchemaEvolutionUtil.createRowCastExecutor(inputType, valueType);
        KeyValue mapped = new KeyValue();
        inputProjection =
                kv -> {
                    InternalRow value = cast.cast(kv.value());
                    return value == kv.value()
                            ? kv
                            : mapped.replace(kv.key(), kv.sequenceNumber(), kv.valueKind(), value)
                                    .setLevel(kv.level());
                };
        return this;
    }

    @Override
    public void write(BinaryRow partition, int bucket, KeyValue data) throws Exception {
        super.write(partition, bucket, project(data));
    }

    @Override
    public void write(BinaryRow partition, int bucket, int totalBuckets, KeyValue data)
            throws Exception {
        super.write(partition, bucket, totalBuckets, project(data));
    }

    private KeyValue project(KeyValue data) {
        return inputProjection == null ? data : inputProjection.apply(data);
    }
}
