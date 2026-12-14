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

package org.apache.paimon.format.shredding;

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.shredding.ShreddingWritePlan;
import org.apache.paimon.types.RowType;

import java.util.List;

/** Creates per-file shredding write plans. */
public interface ShreddingWritePlanFactory {

    RowType logicalRowType();

    boolean shouldCreateWritePlan();

    boolean shouldInferWritePlan();

    int inferBufferRowCount();

    /** Maximum buffered binary row bytes, or unlimited for row-count-only inference. */
    default long inferBufferBytes() {
        return Long.MAX_VALUE;
    }

    ShreddingWritePlan createWritePlan(List<InternalRow> sampleRows);

    /**
     * Reports that a file using the given write plan has been closed successfully.
     *
     * <p>Implementations may use this callback to advance rolling-writer-scoped state. A factory is
     * used sequentially by one rolling writer and is not thread-safe.
     */
    default void onFileCompleted(ShreddingWritePlan writePlan) {}
}
