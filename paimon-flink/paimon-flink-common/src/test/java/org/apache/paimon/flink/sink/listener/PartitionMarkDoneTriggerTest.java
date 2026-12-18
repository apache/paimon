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

package org.apache.paimon.flink.sink.listener;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.flink.FlinkConnectorOptions;
import org.apache.paimon.flink.sink.state.MemoryBackendStateStore;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionTimeExtractor;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PartitionMarkDoneTriggerTest {

    private static final Duration timeInterval = Duration.ofDays(1);
    private static final Duration idleTime = Duration.ofMinutes(15);

    private List<String> pendingPartitions;
    private PartitionMarkDoneTrigger.State state;
    private PartitionTimeExtractor extractor;

    @BeforeEach
    public void before() throws Exception {
        this.pendingPartitions = new ArrayList<>();
        this.state =
                new PartitionMarkDoneTrigger.State() {
                    @Override
                    public List<String> restore() {
                        return new ArrayList<>(pendingPartitions);
                    }

                    @Override
                    public void update(List<String> partitions) {
                        pendingPartitions.clear();
                        pendingPartitions.addAll(partitions);
                    }
                };
        this.extractor = new PartitionTimeExtractor("$dt", "yyyy-MM-dd");
    }

    @Test
    public void testWithoutEndInput() throws Exception {
        PartitionMarkDoneTrigger trigger =
                new PartitionMarkDoneTrigger(
                        state,
                        extractor,
                        timeInterval,
                        idleTime,
                        toEpochMillis("2024-02-01"),
                        false);

        // test not reach partition end + idle time
        trigger.notifyPartition("dt=2024-02-02", toEpochMillis("2024-02-01"));
        List<String> partitions = trigger.donePartitions(false, toEpochMillis("2024-02-03"));
        assertThat(partitions).isEmpty();

        // test state
        assertThat(pendingPartitions).isEmpty();
        trigger.snapshotState();
        assertThat(pendingPartitions).containsOnly("dt=2024-02-02");

        // test trigger
        partitions =
                trigger.donePartitions(false, toEpochMillis("2024-02-03") + idleTime.toMillis());
        assertThat(partitions).isEmpty();
        partitions =
                trigger.donePartitions(
                        false, toEpochMillis("2024-02-03") + idleTime.toMillis() + 1);
        assertThat(partitions).containsOnly("dt=2024-02-02");

        // test state
        trigger.snapshotState();
        assertThat(pendingPartitions).isEmpty();

        // test refresh
        trigger.notifyPartition("dt=2024-02-03", toEpochMillis("2024-02-03"));
        trigger.notifyPartition("dt=2024-02-03", toEpochMillis("2024-02-04") + idleTime.toMillis());
        partitions =
                trigger.donePartitions(
                        false, toEpochMillis("2024-02-04") + idleTime.toMillis() + 1);
        assertThat(partitions).isEmpty();
        partitions =
                trigger.donePartitions(
                        false, toEpochMillis("2024-02-04") + 2 * idleTime.toMillis() + 1);
        assertThat(partitions).containsOnly("dt=2024-02-03");

        // test restore
        pendingPartitions.add("dt=2024-02-04");
        trigger =
                new PartitionMarkDoneTrigger(
                        state,
                        extractor,
                        timeInterval,
                        idleTime,
                        toEpochMillis("2024-02-06"),
                        false);
        partitions = trigger.donePartitions(false, toEpochMillis("2024-02-06"));
        assertThat(partitions).isEmpty();
        partitions =
                trigger.donePartitions(
                        false, toEpochMillis("2024-02-06") + idleTime.toMillis() + 1);
        assertThat(partitions).containsOnly("dt=2024-02-04");
    }

    @ParameterizedTest
    @CsvSource({
        "true,  ,              ,              2025-03-01T11:00:00Z",
        "true,  ,              Asia/Shanghai, 2025-03-01T11:00:00Z",
        "true,  Asia/Shanghai, UTC,           2025-03-01T03:00:00Z",
        "false, Asia/Shanghai, UTC,           2025-03-01T11:00:00Z",
        "false, UTC,           Asia/Shanghai, 2025-03-01T03:00:00Z"
    })
    void testPartitionTimeZone(
            boolean watermark, String watermarkZone, String processZone, String end)
            throws Exception {
        PartitionMarkDoneTrigger trigger =
                createTrigger(watermarkZone, processZone, Duration.ofHours(1));
        assertPartitionEnd(
                trigger, "pt=2025-03-01 10", watermark, Instant.parse(end).toEpochMilli());
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = "Asia/Shanghai")
    void testDefaultProcessingTimeZone(String watermarkZone) throws Exception {
        PartitionMarkDoneTrigger trigger = createTrigger(watermarkZone, null, Duration.ofHours(1));
        long end =
                LocalDateTime.parse("2025-03-01T11:00")
                        .atZone(ZoneId.systemDefault())
                        .toInstant()
                        .toEpochMilli();
        assertPartitionEnd(trigger, "pt=2025-03-01 10", false, end);
    }

    @Test
    void testRepeatedHour() throws Exception {
        PartitionMarkDoneTrigger trigger =
                createTrigger("America/New_York", null, Duration.ofHours(1));
        String partition = "pt=2025-11-02 01";
        trigger.notifyPartition(partition, Instant.parse("2025-11-02T05:45:00Z").toEpochMilli());
        long watermark = Instant.parse("2025-11-02T06:20:00Z").toEpochMilli();
        assertThat(trigger.donePartitions(false, watermark, true)).isEmpty();
        long end = Instant.parse("2025-11-02T07:00:00Z").toEpochMilli();
        assertThat(trigger.donePartitions(false, end, true)).isEmpty();
        assertDoneAfterIdleTime(trigger, partition, true, end);
    }

    @ParameterizedTest
    @CsvSource({
        "2025-11-02 00,   60, 2025-11-02T05:00:00Z",
        "2025-11-02 00, 1440, 2025-11-03T05:00:00Z",
        "2025-03-09 00, 1440, 2025-03-10T04:00:00Z"
    })
    void testDaylightSavingTime(String start, long minutes, String end) throws Exception {
        PartitionMarkDoneTrigger trigger =
                createTrigger("America/New_York", null, Duration.ofMinutes(minutes));
        assertPartitionEnd(trigger, "pt=" + start, true, Instant.parse(end).toEpochMilli());
    }

    private PartitionMarkDoneTrigger createTrigger(
            String watermarkZone, String processZone, Duration interval) throws Exception {
        Options options = new Options();
        options.set(CoreOptions.PARTITION_TIMESTAMP_FORMATTER, "yyyy-MM-dd HH");
        options.set(FlinkConnectorOptions.PARTITION_TIME_INTERVAL, interval);
        options.set(FlinkConnectorOptions.PARTITION_IDLE_TIME_TO_DONE, idleTime);
        if (watermarkZone != null) {
            options.set(CoreOptions.SINK_WATERMARK_TIME_ZONE, watermarkZone);
        }
        if (processZone != null) {
            options.set(CoreOptions.SINK_PROCESS_TIME_ZONE, processZone);
        }
        return PartitionMarkDoneTrigger.create(
                new CoreOptions(options), false, new MemoryBackendStateStore());
    }

    private void assertPartitionEnd(
            PartitionMarkDoneTrigger trigger, String partition, boolean watermark, long end) {
        trigger.notifyPartition(partition, 0L);
        assertDoneAfterIdleTime(trigger, partition, watermark, end);
    }

    private void assertDoneAfterIdleTime(
            PartitionMarkDoneTrigger trigger, String partition, boolean watermark, long end) {
        long deadline = end + idleTime.toMillis();
        assertThat(trigger.donePartitions(false, deadline, watermark)).isEmpty();
        assertThat(trigger.donePartitions(false, deadline + 1, watermark))
                .containsExactly(partition);
    }

    @Test
    public void testWithEndInput() throws Exception {
        PartitionMarkDoneTrigger trigger =
                new PartitionMarkDoneTrigger(
                        state,
                        extractor,
                        timeInterval,
                        idleTime,
                        toEpochMillis("2024-02-01"),
                        true);

        // test not reach partition end + idle time
        trigger.notifyPartition("dt=2024-02-02", toEpochMillis("2024-02-01"));
        List<String> partitions = trigger.donePartitions(true, toEpochMillis("2024-02-03"));
        assertThat(partitions).containsOnly("dt=2024-02-02");
    }

    @Test
    public void testParseNonDateFormattedPartition() throws Exception {
        PartitionMarkDoneTrigger trigger =
                new PartitionMarkDoneTrigger(
                        state,
                        extractor,
                        timeInterval,
                        idleTime,
                        toEpochMillis("2024-02-01"),
                        true);

        assertThat(trigger.extractDateTime("unknown")).isEmpty();
        trigger.notifyPartition("dt=__DEFAULT_PARTITION__", toEpochMillis("2024-02-01"));
        List<String> partitions = trigger.donePartitions(false, toEpochMillis("2024-02-03"));
        assertThat(partitions).isEmpty();
    }

    private long toEpochMillis(String dt) {
        return LocalDateTime.of(LocalDate.parse(dt), LocalTime.MIN)
                .atZone(ZoneId.systemDefault())
                .toInstant()
                .toEpochMilli();
    }
}
