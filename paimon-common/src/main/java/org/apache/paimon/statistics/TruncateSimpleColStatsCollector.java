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

package org.apache.paimon.statistics;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.serializer.Serializer;
import org.apache.paimon.format.SimpleColStats;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.SortUtil;

import java.util.Arrays;
import java.util.regex.Pattern;

/**
 * The truncate stats collector which will report null count, truncated min/max value. Currently,
 * truncation only performs on the {@link BinaryString} and {@code byte[]} values.
 */
public class TruncateSimpleColStatsCollector extends AbstractSimpleColStatsCollector {

    public static final Pattern TRUNCATE_PATTERN = Pattern.compile("TRUNCATE\\((\\d+)\\)");

    private final int length;

    private boolean failed = false;

    public TruncateSimpleColStatsCollector(int length) {
        Preconditions.checkArgument(length > 0, "Truncate length should larger than zero.");
        this.length = length;
    }

    public int getLength() {
        return length;
    }

    @Override
    public void collect(Object field, Serializer<Object> fieldSerializer) {
        if (field == null) {
            nullCount++;
            return;
        }

        // fast fail since the result is not correct
        if (failed) {
            return;
        }

        if (field instanceof byte[]) {
            byte[] bytes = (byte[]) field;
            if (minValue == null || SortUtil.compareBinary(bytes, (byte[]) minValue) < 0) {
                minValue = fieldSerializer.copy(truncateMin(field));
            }
            if (maxValue == null || SortUtil.compareBinary(bytes, (byte[]) maxValue) > 0) {
                Object max = truncateMax(field);
                // may fail
                if (max != null) {
                    if (max != field) {
                        // copied in `truncateMax`
                        maxValue = max;
                    } else {
                        maxValue = fieldSerializer.copy(max);
                    }
                }
            }
            return;
        }

        if (!(field instanceof Comparable)) {
            return;
        }

        Comparable<Object> c = (Comparable<Object>) field;
        if (minValue == null || c.compareTo(minValue) < 0) {
            minValue = fieldSerializer.copy(truncateMin(field));
        }
        if (maxValue == null || c.compareTo(maxValue) > 0) {
            Object max = truncateMax(field);
            // may fail
            if (max != null) {
                if (max != field) {
                    // copied in `truncateMax`
                    maxValue = max;
                } else {
                    maxValue = fieldSerializer.copy(max);
                }
            }
        }
    }

    @Override
    public SimpleColStats convert(SimpleColStats source) {
        Object min = truncateMin(source.min());
        Object max = truncateMax(source.max());
        if (max == null) {
            return new SimpleColStats(null, null, source.nullCount(), source.geometryBounds());
        }
        return new SimpleColStats(min, max, source.nullCount(), source.geometryBounds());
    }

    @Override
    public SimpleColStats result() {
        if (failed) {
            return new SimpleColStats(null, null, nullCount);
        }
        return new SimpleColStats(minValue, maxValue, nullCount);
    }

    /** @return a truncated value less or equal than the old value. */
    private Object truncateMin(Object field) {
        if (field == null) {
            return null;
        }
        if (field instanceof BinaryString) {
            return ((BinaryString) field).substring(0, length);
        } else if (field instanceof byte[]) {
            byte[] bytes = (byte[]) field;
            return bytes.length <= length ? bytes : Arrays.copyOf(bytes, length);
        } else {
            return field;
        }
    }

    /** @return a value greater or equal than the old value. */
    private Object truncateMax(Object field) {
        if (field == null) {
            return null;
        }
        if (field instanceof BinaryString) {
            BinaryString original = ((BinaryString) field);
            BinaryString truncated = original.substring(0, length);

            // No need to increment if the input length is under the truncate length
            if (original.getSizeInBytes() == truncated.getSizeInBytes()) {
                return field;
            }

            StringBuilder truncatedStringBuilder = new StringBuilder(truncated.toString());

            // Try incrementing the code points from the end
            for (int i = length - 1; i >= 0; i--) {
                // Get the offset in the truncated string buffer where the number of unicode
                // characters = i
                int offsetByCodePoint = truncatedStringBuilder.offsetByCodePoints(0, i);
                int nextCodePoint = truncatedStringBuilder.codePointAt(offsetByCodePoint) + 1;
                if (nextCodePoint >= Character.MIN_SURROGATE
                        && nextCodePoint <= Character.MAX_SURROGATE) {
                    nextCodePoint = Character.MAX_SURROGATE + 1;
                }
                // No overflow
                if (nextCodePoint != 0 && Character.isValidCodePoint(nextCodePoint)) {
                    truncatedStringBuilder.setLength(offsetByCodePoint);
                    // Append next code point to the truncated substring
                    truncatedStringBuilder.appendCodePoint(nextCodePoint);
                    return BinaryString.fromString(truncatedStringBuilder.toString());
                }
            }
            failed = true;
            return null; // Cannot find a valid upper bound
        } else if (field instanceof byte[]) {
            byte[] bytes = (byte[]) field;

            // No need to increment if the input length is under the truncate length
            if (bytes.length <= length) {
                return field;
            }

            byte[] truncated = Arrays.copyOf(bytes, length);

            // Try incrementing the bytes from the end
            for (int i = length - 1; i >= 0; i--) {
                // No overflow
                if (truncated[i] != (byte) 0xFF) {
                    truncated[i]++;
                    return Arrays.copyOf(truncated, i + 1);
                }
            }
            failed = true;
            return null; // Cannot find a valid upper bound
        } else {
            return field;
        }
    }
}
