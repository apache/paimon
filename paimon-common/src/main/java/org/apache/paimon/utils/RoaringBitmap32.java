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

package org.apache.paimon.utils;

import org.apache.paimon.annotation.VisibleForTesting;

import org.roaringbitmap.ContainerPointer;
import org.roaringbitmap.RoaringBitmap;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Iterator;
import java.util.Objects;

/** A compressed bitmap for 32-bit integer. */
public class RoaringBitmap32 {

    public static final int MAX_VALUE = Integer.MAX_VALUE;

    private final RoaringBitmap roaringBitmap;

    public RoaringBitmap32() {
        this.roaringBitmap = new RoaringBitmap();
    }

    private RoaringBitmap32(RoaringBitmap roaringBitmap) {
        this.roaringBitmap = roaringBitmap;
    }

    /**
     * Note: the result is read only, do not call any modify operation outside.
     *
     * @return the roaringBitmap
     */
    protected RoaringBitmap get() {
        return roaringBitmap;
    }

    public void add(int x) {
        roaringBitmap.add(x);
    }

    /** Adds an inclusive range of physical positions. */
    public void addRange(Range range) {
        if (range.from == range.to) {
            add(Math.toIntExact(range.from));
        } else {
            roaringBitmap.add(range.from, range.to + 1);
        }
    }

    public void and(RoaringBitmap32 other) {
        roaringBitmap.and(other.roaringBitmap);
    }

    public void or(RoaringBitmap32 other) {
        roaringBitmap.or(other.roaringBitmap);
    }

    public void andNot(RoaringBitmap32 other) {
        roaringBitmap.andNot(other.roaringBitmap);
    }

    public boolean checkedAdd(int x) {
        return roaringBitmap.checkedAdd(x);
    }

    public boolean contains(int x) {
        return roaringBitmap.contains(x);
    }

    /** Returns whether every position in the given half-open range is set. */
    public boolean containsRange(long startInclusive, long endExclusive) {
        return roaringBitmap.rangeCardinality(startInclusive, endExclusive)
                == endExclusive - startInclusive;
    }

    /** Returns the number of set positions in the given non-negative, half-open range. */
    public long rangeCardinality(long startInclusive, long endExclusive) {
        if (startInclusive >= endExclusive) {
            return 0L;
        }
        long clampedStart = Math.max(0L, startInclusive);
        long maxExclusive = (long) MAX_VALUE + 1L;
        if (clampedStart >= maxExclusive) {
            return 0L;
        }
        long clampedEnd = Math.min(endExclusive, maxExclusive);
        return clampedStart >= clampedEnd
                ? 0L
                : roaringBitmap.rangeCardinality(clampedStart, clampedEnd);
    }

    public boolean isEmpty() {
        return roaringBitmap.isEmpty();
    }

    public long getCardinality() {
        return roaringBitmap.getLongCardinality();
    }

    public int first() {
        return roaringBitmap.first();
    }

    public int last() {
        return roaringBitmap.last();
    }

    public long nextValue(int fromValue) {
        return roaringBitmap.nextValue(fromValue);
    }

    public long previousValue(int fromValue) {
        return roaringBitmap.previousValue(fromValue);
    }

    public boolean intersects(long minimum, long supremum) {
        return roaringBitmap.intersects(minimum, supremum);
    }

    public RoaringBitmap32 limit(int k) {
        return new RoaringBitmap32(roaringBitmap.limit(k));
    }

    public void remove(int position) {
        roaringBitmap.remove(position);
    }

    public RoaringBitmap32 clone() {
        return new RoaringBitmap32(roaringBitmap.clone());
    }

    public void serialize(DataOutput out) throws IOException {
        roaringBitmap.runOptimize();
        roaringBitmap.serialize(out);
    }

    public byte[] serialize() {
        roaringBitmap.runOptimize();
        ByteBuffer buffer = ByteBuffer.allocate(roaringBitmap.serializedSizeInBytes());
        roaringBitmap.serialize(buffer);
        return buffer.array();
    }

    public void deserialize(DataInput in) throws IOException {
        roaringBitmap.deserialize(in, null);
    }

    public void deserialize(ByteBuffer buffer) throws IOException {
        roaringBitmap.deserialize(buffer);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        RoaringBitmap32 that = (RoaringBitmap32) o;
        return Objects.equals(this.roaringBitmap, that.roaringBitmap);
    }

    public void clear() {
        roaringBitmap.clear();
    }

    /**
     * Estimates the retained heap size of this bitmap, including per-container object and array
     * overhead for sparse bitmaps.
     */
    public long estimatedMemoryBytes() {
        return estimatedMemoryBytes(roaringBitmap);
    }

    static long estimatedMemoryBytes(RoaringBitmap bitmap) {
        long size = 128L + bitmap.getLongSizeInBytes();
        ContainerPointer pointer = bitmap.getContainerPointer();
        while (pointer.getContainer() != null) {
            size += 64L;
            pointer.advance();
        }
        return size;
    }

    public void flip(final long rangeStart, final long rangeEnd) {
        roaringBitmap.flip(rangeStart, rangeEnd);
    }

    public Iterator<Integer> iterator() {
        return roaringBitmap.iterator();
    }

    public RoaringNavigableMap64 toNavigable64() {
        RoaringNavigableMap64 result64 = new RoaringNavigableMap64();
        Iterator<Integer> iterator = iterator();
        while (iterator.hasNext()) {
            result64.add(iterator.next());
        }
        result64.runOptimize();
        return result64;
    }

    @Override
    public String toString() {
        return roaringBitmap.toString();
    }

    @VisibleForTesting
    public static RoaringBitmap32 bitmapOf(int... dat) {
        RoaringBitmap32 roaringBitmap32 = new RoaringBitmap32();
        for (int ele : dat) {
            roaringBitmap32.add(ele);
        }
        return roaringBitmap32;
    }

    public static RoaringBitmap32 bitmapOfRange(long min, long max) {
        return new RoaringBitmap32(RoaringBitmap.bitmapOfRange(min, max));
    }

    public static RoaringBitmap32 and(final RoaringBitmap32 x1, final RoaringBitmap32 x2) {
        return new RoaringBitmap32(RoaringBitmap.and(x1.roaringBitmap, x2.roaringBitmap));
    }

    public static RoaringBitmap32 or(final RoaringBitmap32 x1, final RoaringBitmap32 x2) {
        return new RoaringBitmap32(RoaringBitmap.or(x1.roaringBitmap, x2.roaringBitmap));
    }

    public static RoaringBitmap32 or(Iterator<RoaringBitmap32> iterator) {
        return new RoaringBitmap32(
                RoaringBitmap.or(
                        new Iterator<RoaringBitmap>() {
                            @Override
                            public boolean hasNext() {
                                return iterator.hasNext();
                            }

                            @Override
                            public RoaringBitmap next() {
                                return iterator.next().roaringBitmap;
                            }
                        }));
    }

    public static RoaringBitmap32 andNot(final RoaringBitmap32 x1, final RoaringBitmap32 x2) {
        return new RoaringBitmap32(RoaringBitmap.andNot(x1.roaringBitmap, x2.roaringBitmap));
    }
}
