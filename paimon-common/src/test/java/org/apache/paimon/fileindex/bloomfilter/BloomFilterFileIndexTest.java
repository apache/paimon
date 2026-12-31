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

package org.apache.paimon.fileindex.bloomfilter;

import org.apache.paimon.fileindex.FileIndexReader;
import org.apache.paimon.fileindex.FileIndexWriter;
import org.apache.paimon.fs.ByteArraySeekableStream;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.DataTypes;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Random;

/** Tests for {@link BloomFilterFileIndex}. */
public class BloomFilterFileIndexTest {

    private static final Random RANDOM = new Random();

    @Test
    public void testAddFindByRandom() {
        BloomFilterFileIndex filter =
                new BloomFilterFileIndex(
                        DataTypes.BYTES(),
                        new Options(
                                new HashMap<String, String>() {
                                    {
                                        put("items", "10000");
                                        put("fpp", "0.02");
                                    }
                                }));
        FileIndexWriter writer = filter.createWriter();
        List<byte[]> testData = new ArrayList<>();

        for (int i = 0; i < 10000; i++) {
            testData.add(random());
        }

        // test empty bytes
        testData.add(new byte[0]);

        testData.forEach(writer::write);

        byte[] serializedBytes = writer.serializedBytes();
        FileIndexReader reader =
                filter.createReader(
                        new ByteArraySeekableStream(serializedBytes), 0, serializedBytes.length);

        for (byte[] bytes : testData) {
            Assertions.assertThat(reader.visitEqual(null, bytes).remain()).isTrue();
        }

        int errorCount = 0;
        int num = 1000000;
        for (int i = 0; i < num; i++) {
            byte[] ra = random();
            if (reader.visitEqual(null, ra).remain()) {
                errorCount++;
            }
        }

        // ffp should be less than 0.03
        Assertions.assertThat((double) errorCount / num).isLessThan(0.03);
    }

    @Test
    public void testAddFindByRandomLong() {
        BloomFilterFileIndex filter =
                new BloomFilterFileIndex(
                        DataTypes.BIGINT(),
                        new Options(
                                new HashMap<String, String>() {
                                    {
                                        put("items", "10000");
                                        put("fpp", "0.02");
                                    }
                                }));
        FileIndexWriter writer = filter.createWriter();
        List<Long> testData = new ArrayList<>();

        for (int i = 0; i < 10000; i++) {
            testData.add(RANDOM.nextLong());
        }

        testData.forEach(writer::write);

        byte[] serializedBytes = writer.serializedBytes();
        FileIndexReader reader =
                filter.createReader(
                        new ByteArraySeekableStream(serializedBytes), 0, serializedBytes.length);

        for (Long value : testData) {
            Assertions.assertThat(reader.visitEqual(null, value).remain()).isTrue();
        }

        int errorCount = 0;
        int num = 1000000;
        for (int i = 0; i < num; i++) {
            Long ra = RANDOM.nextLong();
            if (reader.visitEqual(null, ra).remain()) {
                errorCount++;
            }
        }

        // ffp should be less than 0.03
        Assertions.assertThat((double) errorCount / num).isLessThan(0.03);
    }

    @Test
    public void testRejectsInvalidOptions() {
        // fpp must be a probability in (0, 1): a percentage-shaped value, zero, or >= 1 is rejected
        // at write time with a message naming the option, instead of a bare
        // NegativeArraySizeException
        // or a silently useless one-byte filter.
        Assertions.assertThatThrownBy(() -> createWriter("10000", "10"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'fpp'");
        Assertions.assertThatThrownBy(() -> createWriter("10000", "0"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'fpp'");
        Assertions.assertThatThrownBy(() -> createWriter("10000", "1.0"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'fpp'");
        Assertions.assertThatThrownBy(() -> createWriter("10000", "-0.1"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'fpp'");

        // items must be positive.
        Assertions.assertThatThrownBy(() -> createWriter("0", "0.1"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'items'");

        // a huge items count would overflow the bit-set size; reject instead of allocating a
        // negative-length array.
        Assertions.assertThatThrownBy(() -> createWriter(String.valueOf(Integer.MAX_VALUE), "0.1"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("bits");

        // a valid configuration still builds.
        createWriter("10000", "0.02");
    }

    @Test
    public void testUnsignedHashFunctionCountNullAndTruncatedPayload() {
        Options options = new Options();
        options.set("items", "100");
        options.set("fpp", "1e-40");
        BloomFilterFileIndex filter = new BloomFilterFileIndex(DataTypes.BIGINT(), options);
        FileIndexWriter writer = filter.createWriter();
        writer.write(42L);
        byte[] serializedBytes = writer.serializedBytes();
        // numHashFunctions = round(-log2(1e-40)) = 133 (>= 128, negative if byte 3 is signed).
        Assertions.assertThat(serializedBytes[3] & 0xFF).isGreaterThanOrEqualTo(128);

        FileIndexReader reader =
                filter.createReader(
                        new ByteArraySeekableStream(serializedBytes), 0, serializedBytes.length);
        Assertions.assertThat(reader.visitEqual(null, 42L).remain()).isTrue();
        Assertions.assertThat(reader.visitEqual(null, 999L).remain()).isFalse();
        Assertions.assertThat(reader.visitEqual(null, null).remain()).isFalse();
        Assertions.assertThat(reader.visitIn(null, Arrays.asList(999L, null)).remain()).isFalse();
        Assertions.assertThat(reader.visitIn(null, Arrays.asList(42L, null)).remain()).isTrue();

        byte[] truncated = new byte[3];
        Assertions.assertThatThrownBy(
                        () ->
                                filter.createReader(
                                        new ByteArraySeekableStream(truncated),
                                        0,
                                        truncated.length))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("payload length");
    }

    private static FileIndexWriter createWriter(String items, String fpp) {
        Options options = new Options();
        options.set("items", items);
        options.set("fpp", fpp);
        return new BloomFilterFileIndex(DataTypes.BYTES(), options).createWriter();
    }

    private byte[] random() {
        byte[] b = new byte[Math.abs(RANDOM.nextInt(400) + 1)];
        RANDOM.nextBytes(b);
        return b;
    }
}
