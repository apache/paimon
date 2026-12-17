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

package org.apache.paimon.globalindex;

import org.apache.paimon.predicate.FieldRef;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** A reader that can plan a bounded range before any of its shards start reading files. */
public interface RangePlanningGlobalIndexReader extends GlobalIndexReader {

    /** A single-use lookup with the files selected during planning. */
    @FunctionalInterface
    interface RangeScan {
        /** Skip the combined scan, but let the evaluator try each bound separately. */
        RangeScan BOUNDS_ONLY = () -> CompletableFuture.completedFuture(Optional.empty());

        CompletableFuture<Optional<GlobalIndexResult>> execute();
    }

    /**
     * An absent plan rules out both the range and the individual bounds. Return {@link
     * RangeScan#BOUNDS_ONLY} if a bound may still be useful but the combined scan is known to be
     * unavailable. Wrappers must propagate this decision before starting any sibling scans.
     */
    Optional<RangeScan> planRange(
            FieldRef field, Object from, Object to, boolean fromInclusive, boolean toInclusive);

    static Optional<RangeScan> planRange(
            GlobalIndexReader reader,
            FieldRef field,
            Object from,
            Object to,
            boolean fromInclusive,
            boolean toInclusive) {
        if (reader instanceof RangePlanningGlobalIndexReader) {
            return ((RangePlanningGlobalIndexReader) reader)
                    .planRange(field, from, to, fromInclusive, toInclusive);
        }
        return Optional.of(() -> reader.visitRange(field, from, to, fromInclusive, toInclusive));
    }

    @Override
    default CompletableFuture<Optional<GlobalIndexResult>> visitRange(
            FieldRef field, Object from, Object to, boolean fromInclusive, boolean toInclusive) {
        return planRange(field, from, to, fromInclusive, toInclusive)
                .map(RangeScan::execute)
                .orElseGet(() -> CompletableFuture.completedFuture(Optional.empty()));
    }
}
