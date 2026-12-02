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

package dev.vortex.jni;

/** Native methods for Vortex scan operations. */
public final class NativeScan {

    static {
        NativeLoader.loadJni();
    }

    private NativeScan() {}

    /**
     * Creates a lazy scan over a data source.
     *
     * <p>Selection codes: 0 = all rows, 1 = include {@code selectionIndices}, 2 = exclude {@code
     * selectionIndices}, 3 = include {@code selectionRoaringBitmap}, 4 = exclude {@code
     * selectionRoaringBitmap}. The bitmap is a portable serialized Roaring64 bitmap.
     */
    public static native long create(
            long dataSourcePtr,
            long projectionExprPtr,
            long filterExprPtr,
            boolean hasRowRangeBegin,
            long rowRangeBegin,
            boolean hasRowRangeEnd,
            long rowRangeEnd,
            long[] selectionIndices,
            byte[] selectionRoaringBitmap,
            byte selectionModeCode,
            boolean hasLimit,
            long limit,
            boolean ordered,
            int splitConcurrency);

    public static native void free(long scanPtr);

    public static native void arrowSchema(long sessionPtr, long scanPtr, long arrowSchemaOutAddr);

    public static native void partitionCount(long scanPtr, long[] resultOut);

    /** Returns the next partition pointer, or 0 when exhausted. */
    public static native long nextPartition(long scanPtr);
}
