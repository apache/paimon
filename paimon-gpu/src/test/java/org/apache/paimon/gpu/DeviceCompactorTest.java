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

package org.apache.paimon.gpu;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.concurrent.CancellationException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests that {@link DeviceCompactor} starts no device work for a cancelled caller or after it is
 * closed, and that the rewriters' statistics stay bounded. No device is used.
 */
public class DeviceCompactorTest {

    /**
     * A BIGINT key and 32 DOUBLE values: at 33,554,433 rows the capacity is 2^26, and 32 double
     * slots of it are 2^31 elements, beyond the kernels' int offsets. The batch is refused before
     * any buffer is sized; one row fewer fits. No buffer is allocated.
     */
    @Test
    public void testRefusesABatchItsBuffersCannotIndex() {
        java.util.List<DataField> values = new java.util.ArrayList<>();
        values.add(new DataField(0, "k", DataTypes.BIGINT().notNull()));
        for (int i = 1; i <= 32; i++) {
            values.add(new DataField(i, "d" + i, DataTypes.DOUBLE()));
        }
        RowType key =
                new RowType(
                        Collections.singletonList(
                                new DataField(
                                        SpecialFields.KEY_FIELD_ID_START,
                                        SpecialFields.KEY_FIELD_PREFIX + "k",
                                        DataTypes.BIGINT().notNull())));
        KvLayout layout = KvLayout.of(key, new RowType(values), options(), new StringBuilder());
        assertThat(layout).isNotNull();

        assertThat(DeviceCompactor.unindexable(layout, 33_554_433L, 0))
                .contains("double columns of 2147483648 elements");
        assertThat(DeviceCompactor.unindexable(layout, 33_554_432L, 0)).isNull();
        // String bytes are bounded the same way: one string column of 3 GiB per batch.
        RowType withString =
                new RowType(
                        java.util.Arrays.asList(
                                new DataField(0, "k", DataTypes.BIGINT().notNull()),
                                new DataField(1, "s", DataTypes.STRING())));
        KvLayout strings = KvLayout.of(key, withString, options(), new StringBuilder());
        assertThat(strings).isNotNull();
        assertThat(DeviceCompactor.unindexable(strings, 1_000, 3L << 30)).contains("string bytes");
        assertThat(DeviceCompactor.unindexable(strings, 1_000, 1L << 20)).isNull();
    }

    @Test
    public void testClosedCompactorTakesNoBatch() {
        DeviceCompactor device = new DeviceCompactor(layout());
        device.close();

        assertThatThrownBy(() -> compact(device)).isInstanceOf(CancellationException.class);
    }

    @Test
    public void testInterruptedCallerTakesNoBatch() {
        DeviceCompactor device = new DeviceCompactor(layout());
        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(() -> compact(device)).isInstanceOf(InterruptedException.class);
        } finally {
            Thread.interrupted();
            device.close();
        }
    }

    @Test
    public void testStatsCountEveryCpuCompactionButKeepFewReasons() {
        GpuMergeTreeCompactRewriter.Stats stats = new GpuMergeTreeCompactRewriter.Stats();
        for (int i = 0; i < 1000; i++) {
            stats.cpu("reason " + i);
        }

        assertThat(stats.toString())
                .contains("cpu compactions=1000 [reason 0, reason 1, reason 2]")
                .doesNotContain("reason 3");
    }

    private static void compact(DeviceCompactor device) throws InterruptedException {
        device.compact(
                Collections.singletonList("/nowhere.parquet"), 1, 0, "/out.parquet", true, 0);
    }

    private static KvLayout layout() {
        RowType key =
                new RowType(
                        Collections.singletonList(
                                new DataField(
                                        SpecialFields.KEY_FIELD_ID_START,
                                        SpecialFields.KEY_FIELD_PREFIX + "k",
                                        DataTypes.BIGINT().notNull())));
        RowType value =
                new RowType(
                        Collections.singletonList(
                                new DataField(0, "k", DataTypes.BIGINT().notNull())));
        return KvLayout.of(key, value, options(), new StringBuilder());
    }

    private static CoreOptions options() {
        Options options = new Options();
        options.set("file.format", "parquet");
        options.set("file.compression", "zstd");
        return new CoreOptions(options);
    }
}
