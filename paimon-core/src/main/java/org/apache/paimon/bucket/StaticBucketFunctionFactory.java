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

package org.apache.paimon.bucket;

import org.apache.paimon.options.Options;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.RowType;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * A single-key bucket mapping that engines can reproduce across tables and in shuffle exchanges.
 *
 * <p>Equal keys of the same type must map to the same bucket for a given provider identifier and
 * bucket count. All parameters, including any hash seed, must be fixed by the immutable identifier.
 * Use a new identifier for any mapping change, including when migrating an existing provider.
 */
public abstract class StaticBucketFunctionFactory implements BucketFunctionFactory {

    /** Creates a function from the key type alone, independent of column name and nullability. */
    public abstract BucketFunction create(DataType keyType);

    @Override
    public final BucketFunction create(RowType bucketKeyType, Options tableOptions) {
        checkArgument(bucketKeyType.getFieldCount() == 1, "Expected a single bucket key.");
        return create(bucketKeyType.getTypeAt(0).nullable());
    }
}
