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

import java.io.ByteArrayInputStream;

/**
 * Combining Delta Encoding and Varints Encoding, suitable for integer sequences that are increasing
 * or not significantly different.
 */
public class DeltaVarintCompressor {

    // Compresses a long array using delta encoding, ZigZag transformation, and Varints encoding
    public static byte[] compress(long[] data) {
        if (data == null || data.length == 0) {
            return new byte[0];
        }

        // First pass: compute the exact encoded size without allocating.
        long size = varintSize(data[0]);
        long previous = data[0];
        for (int i = 1; i < data.length; i++) {
            long current = data[i];
            size += varintSize(current - previous);
            previous = current;
        }
        checkIndexSize(size);

        // Second pass: encode into a precisely sized buffer.
        byte[] out = new byte[(int) size];
        int pos = 0;
        previous = data[0];
        pos = encodeVarint(previous, out, pos);
        for (int i = 1; i < data.length; i++) {
            long current = data[i];
            pos = encodeVarint(current - previous, out, pos);
            previous = current;
        }
        return out;
    }

    // Compresses a LongArrayList directly, avoiding a copy into a temporary long[].
    public static byte[] compressLongArrayList(LongArrayList data) {
        if (data == null || data.size() == 0) {
            return new byte[0];
        }

        int count = data.size();
        // First pass: compute the exact encoded size without allocating.
        long size = varintSize(data.get(0));
        long previous = data.get(0);
        for (int i = 1; i < count; i++) {
            long current = data.get(i);
            size += varintSize(current - previous);
            previous = current;
        }
        checkIndexSize(size);

        // Second pass: encode into a precisely sized buffer.
        byte[] out = new byte[(int) size];
        int pos = 0;
        previous = data.get(0);
        pos = encodeVarint(previous, out, pos);
        for (int i = 1; i < count; i++) {
            long current = data.get(i);
            pos = encodeVarint(current - previous, out, pos);
            previous = current;
        }
        return out;
    }

    // Decompresses a byte array back to the original long array
    public static long[] decompress(byte[] compressed) {
        return decompress(compressed, false);
    }

    /** Decodes indexes, optionally rejecting 64-bit varint and delta overflow. */
    public static long[] decompress(byte[] compressed, boolean strict) {
        if (compressed == null || compressed.length == 0) {
            return new long[0];
        }

        ByteArrayInputStream in = new ByteArrayInputStream(compressed);
        // Pre-allocate space
        LongArrayList deltas = new LongArrayList(compressed.length);
        while (in.available() > 0) {
            // Decode Varints and reverse ZigZag
            deltas.add(decodeVarint(in, strict));
        }

        long[] result = new long[deltas.size()];
        // Restore the first element
        result[0] = deltas.get(0);
        for (int i = 1; i < result.length; i++) {
            // Reconstruct using deltas
            result[i] =
                    strict
                            ? Math.addExact(result[i - 1], deltas.get(i))
                            : result[i - 1] + deltas.get(i);
        }
        return result;
    }

    // Number of bytes a value occupies after ZigZag and Varints encoding.
    private static int varintSize(long value) {
        long tmp = (value << 1) ^ (value >> 63);
        int size = 1;
        while ((tmp & ~0x7FL) != 0) {
            size++;
            tmp >>>= 7;
        }
        return size;
    }

    // Encodes a value using ZigZag and Varints into out starting at pos, returning the new pos.
    private static int encodeVarint(long value, byte[] out, int pos) {
        long tmp = (value << 1) ^ (value >> 63);
        while ((tmp & ~0x7FL) != 0) {
            out[pos++] = (byte) (((int) tmp & 0x7F) | 0x80);
            tmp >>>= 7;
        }
        out[pos++] = (byte) tmp;
        return pos;
    }

    // The BLOB footer stores the index length as a signed 32-bit little-endian int.
    private static void checkIndexSize(long size) {
        if (size > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Compressed index too large: " + size + " bytes");
        }
    }

    // Decodes a Varints-encoded value and reverses ZigZag transformation
    private static long decodeVarint(ByteArrayInputStream in, boolean strict) {
        long result = 0;
        int shift = 0;
        while (true) {
            long b = in.read();
            if (b == -1) {
                throw new RuntimeException("Unexpected end of input");
            }
            if (strict && shift == 63 && (b & 0xFE) != 0) {
                throw new RuntimeException("Varint overflow");
            }
            // Extract 7 bits
            result |= (b & 0x7F) << shift;
            // MSB is 0, end of encoding
            if ((b & 0x80) == 0) {
                break;
            }
            shift += 7;
            if (shift > 63) {
                throw new RuntimeException("Varint overflow");
            }
        }
        // Reverse ZigZag transformation
        long zigzag = result >>> 1;
        return (result & 1) == 0 ? zigzag : (~zigzag);
    }
}
