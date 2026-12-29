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
import org.apache.paimon.flink.sink.state.OperatorBackendStateStore;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionTimeExtractor;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.apache.flink.streaming.api.operators.collect.utils.MockOperatorStateStore;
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

    @Test
    void testDatePartitionWithWatermarkTimeZone() throws Exception {
        RowType partitionType = RowType.of(new DataType[] {DataTypes.DATE()}, new String[] {"dt"});
        Options options = new Options();
        options.set(CoreOptions.PARTITION_DEFAULT_NAME, "0");
        options.set(CoreOptions.PARTITION_TIMESTAMP_FORMATTER, "yyyy-MM-dd");
        options.set(CoreOptions.SINK_WATERMARK_TIME_ZONE, "Asia/Shanghai");
        options.set(FlinkConnectorOptions.PARTITION_TIME_INTERVAL, timeInterval);
        options.set(FlinkConnectorOptions.PARTITION_IDLE_TIME_TO_DONE, idleTime);
        PartitionMarkDoneTrigger trigger =
                PartitionMarkDoneTrigger.create(
                        new CoreOptions(options),
                        partitionType,
                        false,
                        new MemoryBackendStateStore());

        // Epoch day 20148 is 2025-03-01. The day ends at midnight in Shanghai.
        String partition = "dt=20148/";
        trigger.notifyPartition("dt=0/", 0L);
        trigger.notifyPartition(partition, 0L);
        long end = Instant.parse("2025-03-01T16:00:00Z").toEpochMilli();
        assertThat(trigger.donePartitions(false, end, true)).isEmpty();
        assertDoneAfterIdleTime(trigger, partition, true, end);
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

    @Test
    void testRepeatedHalfHour() throws Exception {
        Options options = new Options();
        options.set(CoreOptions.PARTITION_TIMESTAMP_FORMATTER, "yyyy-MM-dd HH:mm");
        options.set(CoreOptions.SINK_WATERMARK_TIME_ZONE, "America/New_York");
        options.set(FlinkConnectorOptions.PARTITION_TIME_INTERVAL, Duration.ofMinutes(30));
        options.set(FlinkConnectorOptions.PARTITION_IDLE_TIME_TO_DONE, Duration.ofMinutes(5));
        PartitionMarkDoneTrigger trigger =
                PartitionMarkDoneTrigger.create(
                        new CoreOptions(options), false, new MemoryBackendStateStore());

        String partition = "pt=2025-11-02 01%3A00/";
        trigger.notifyPartition(partition, Instant.parse("2025-11-02T05:10:00Z").toEpochMilli());

        // The second 01:00-01:30 interval ends at 06:30 UTC.
        long watermark = Instant.parse("2025-11-02T06:05:00Z").toEpochMilli();
        assertThat(trigger.donePartitions(false, watermark, true)).isEmpty();
        long deadline = Instant.parse("2025-11-02T06:35:00Z").toEpochMilli();
        assertThat(trigger.donePartitions(false, deadline, true)).isEmpty();
        assertThat(trigger.donePartitions(false, deadline + 1, true)).containsExactly(partition);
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

    @Test
    public void testDatePartition() throws Exception {
        RowType partitionType = RowType.of(new DataType[] {DataTypes.DATE()}, new String[] {"dt"});
        PartitionMarkDoneTrigger trigger =
                new PartitionMarkDoneTrigger(
                        state,
                        extractor,
                        partitionType,
                        timeInterval,
                        idleTime,
                        toEpochMillis("2025-03-01"),
                        false);

        // 1) legacyPartitionName = true, default __DEFAULT_PARTITION__
        assertThat(trigger.extractDateTime("dt=20148/"))
                .contains(LocalDate.of(2025, 3, 1).atStartOfDay());
        assertThat(trigger.extractDateTime("dt=-1/"))
                .contains(LocalDate.of(1969, 12, 31).atStartOfDay());
        assertThat(trigger.extractDateTime("dt=0/"))
                .contains(LocalDate.of(1970, 1, 1).atStartOfDay());
        assertThat(trigger.extractDateTime("dt=2025-03-01/"))
                .contains(LocalDate.of(2025, 3, 1).atStartOfDay());
        assertThat(trigger.extractDateTime("dt=__DEFAULT_PARTITION__/")).isEmpty();

        trigger.notifyPartition("dt=20148/", toEpochMillis("2025-03-01"));
        assertThat(trigger.donePartitions(false, toEpochMillis("2025-03-02") + idleTime.toMillis()))
                .isEmpty();
        assertThat(
                        trigger.donePartitions(
                                false, toEpochMillis("2025-03-02") + idleTime.toMillis() + 1))
                .containsOnly("dt=20148/");

        RowType compositePartitionType =
                RowType.of(
                        new DataType[] {DataTypes.DATE(), DataTypes.STRING()},
                        new String[] {"dt", "hr"});
        PartitionMarkDoneTrigger compositeTrigger =
                new PartitionMarkDoneTrigger(
                        state,
                        new PartitionTimeExtractor("$dt $hr", "yyyy-MM-dd HH"),
                        compositePartitionType,
                        Duration.ofHours(1),
                        idleTime,
                        toEpochMillis("2025-03-01"),
                        false);

        assertThat(compositeTrigger.extractDateTime("dt=20148/hr=12/"))
                .contains(LocalDateTime.of(2025, 3, 1, 12, 0));
        compositeTrigger.notifyPartition("dt=20148/hr=12/", toEpochMillis("2025-03-01"));
        long compositeTriggerTime =
                LocalDateTime.of(2025, 3, 1, 13, 0)
                                .atZone(ZoneId.systemDefault())
                                .toInstant()
                                .toEpochMilli()
                        + idleTime.toMillis()
                        + 1;
        assertThat(compositeTrigger.donePartitions(false, compositeTriggerTime))
                .containsOnly("dt=20148/hr=12/");

        // 2) legacyPartitionName = true, numeric defaultPartitionName = "0"
        PartitionMarkDoneTrigger customDefaultTrigger =
                new PartitionMarkDoneTrigger(
                        state,
                        extractor,
                        partitionType,
                        "0",
                        true,
                        timeInterval,
                        idleTime,
                        toEpochMillis("2025-03-01"),
                        false);
        assertThat(customDefaultTrigger.extractDateTime("dt=0/")).isEmpty();
        assertThat(customDefaultTrigger.extractDateTime("dt=-1/"))
                .contains(LocalDate.of(1969, 12, 31).atStartOfDay());
        assertThat(customDefaultTrigger.extractDateTime("dt=20148/"))
                .contains(LocalDate.of(2025, 3, 1).atStartOfDay());
        customDefaultTrigger.notifyPartition("dt=0/", toEpochMillis("2025-03-01"));
        customDefaultTrigger.notifyPartition("dt=20148/", toEpochMillis("2025-03-01"));
        assertThat(
                        customDefaultTrigger.donePartitions(
                                false, toEpochMillis("2025-03-02") + idleTime.toMillis() + 1))
                .containsOnly("dt=20148/");

        // 3) legacyPartitionName = false, numeric defaultPartitionName = "0" (via create)
        Options options = new Options();
        options.set(CoreOptions.PARTITION_DEFAULT_NAME, "0");
        options.set(CoreOptions.PARTITION_GENERATE_LEGACY_NAME, false);
        options.set(CoreOptions.PARTITION_TIMESTAMP_PATTERN, "$dt");
        options.set(CoreOptions.PARTITION_TIMESTAMP_FORMATTER, "yyyy-MM-dd");
        options.set(FlinkConnectorOptions.PARTITION_TIME_INTERVAL, timeInterval);
        options.set(FlinkConnectorOptions.PARTITION_IDLE_TIME_TO_DONE, idleTime);
        options.set(CoreOptions.PARTITION_MARK_DONE_WHEN_END_INPUT, false);
        PartitionMarkDoneTrigger createdTrigger =
                PartitionMarkDoneTrigger.create(
                        new CoreOptions(options),
                        partitionType,
                        false,
                        new OperatorBackendStateStore(new MockOperatorStateStore()));
        assertThat(createdTrigger.extractDateTime("dt=0/")).isEmpty();
        assertThat(createdTrigger.extractDateTime("dt=2025-03-01/"))
                .contains(LocalDate.of(2025, 3, 1).atStartOfDay());
        createdTrigger.notifyPartition("dt=0/", toEpochMillis("2025-03-01"));
        createdTrigger.notifyPartition("dt=2025-03-01/", toEpochMillis("2025-03-01"));
        assertThat(
                        createdTrigger.donePartitions(
                                false, toEpochMillis("2025-03-02") + idleTime.toMillis() + 1))
                .containsOnly("dt=2025-03-01/");

        // 4) legacyPartitionName = false, default __DEFAULT_PARTITION__
        PartitionMarkDoneTrigger nonLegacyTrigger =
                new PartitionMarkDoneTrigger(
                        state,
                        extractor,
                        partitionType,
                        CoreOptions.PARTITION_DEFAULT_NAME.defaultValue(),
                        false,
                        timeInterval,
                        idleTime,
                        toEpochMillis("2025-03-01"),
                        false);
        assertThat(nonLegacyTrigger.extractDateTime("dt=12345/")).isEmpty();
        assertThat(nonLegacyTrigger.extractDateTime("dt=0/")).isEmpty();
        assertThat(nonLegacyTrigger.extractDateTime("dt=-1/")).isEmpty();
        assertThat(nonLegacyTrigger.extractDateTime("dt=2025-03-01/"))
                .contains(LocalDate.of(2025, 3, 1).atStartOfDay());
        nonLegacyTrigger.notifyPartition("dt=12345/", toEpochMillis("2025-03-01"));
        nonLegacyTrigger.notifyPartition("dt=0/", toEpochMillis("2025-03-01"));
        nonLegacyTrigger.notifyPartition("dt=-1/", toEpochMillis("2025-03-01"));
        nonLegacyTrigger.notifyPartition("dt=2025-03-01/", toEpochMillis("2025-03-01"));
        assertThat(
                        nonLegacyTrigger.donePartitions(
                                false, toEpochMillis("2025-03-02") + idleTime.toMillis() + 1))
                .containsOnly("dt=2025-03-01/");

        // 5) legacyPartitionName = true, parseable defaultPartitionName = "2000-01-01"
        PartitionMarkDoneTrigger parseableDefaultLegacyTrigger =
                new PartitionMarkDoneTrigger(
                        state,
                        extractor,
                        partitionType,
                        "2000-01-01",
                        true,
                        timeInterval,
                        idleTime,
                        toEpochMillis("2025-03-01"),
                        false);
        assertThat(parseableDefaultLegacyTrigger.extractDateTime("dt=2000-01-01/")).isEmpty();
        int y2kEpochDay = (int) LocalDate.of(2000, 1, 1).toEpochDay();
        assertThat(parseableDefaultLegacyTrigger.extractDateTime("dt=" + y2kEpochDay + "/"))
                .contains(LocalDate.of(2000, 1, 1).atStartOfDay());
        parseableDefaultLegacyTrigger.notifyPartition(
                "dt=2000-01-01/", toEpochMillis("2025-03-01"));
        parseableDefaultLegacyTrigger.notifyPartition(
                "dt=" + y2kEpochDay + "/", toEpochMillis("2025-03-01"));
        assertThat(parseableDefaultLegacyTrigger.donePartitions(false, toEpochMillis("2025-03-03")))
                .containsOnly("dt=" + y2kEpochDay + "/");

        // 6) legacyPartitionName = false, parseable defaultPartitionName = "2000-01-01"
        PartitionMarkDoneTrigger parseableDefaultNonLegacyTrigger =
                new PartitionMarkDoneTrigger(
                        state,
                        extractor,
                        partitionType,
                        "2000-01-01",
                        false,
                        timeInterval,
                        idleTime,
                        toEpochMillis("2025-03-01"),
                        false);
        assertThat(parseableDefaultNonLegacyTrigger.extractDateTime("dt=2000-01-01/")).isEmpty();
        assertThat(parseableDefaultNonLegacyTrigger.extractDateTime("dt=2025-03-01/"))
                .contains(LocalDate.of(2025, 3, 1).atStartOfDay());
        parseableDefaultNonLegacyTrigger.notifyPartition(
                "dt=2000-01-01/", toEpochMillis("2025-03-01"));
        parseableDefaultNonLegacyTrigger.notifyPartition(
                "dt=2025-03-01/", toEpochMillis("2025-03-01"));
        assertThat(
                        parseableDefaultNonLegacyTrigger.donePartitions(
                                false, toEpochMillis("2025-03-03")))
                .containsOnly("dt=2025-03-01/");

        // 7) null pattern/formatter (uses first partition key) with parseable default
        PartitionMarkDoneTrigger defaultPatternTrigger =
                new PartitionMarkDoneTrigger(
                        state,
                        new PartitionTimeExtractor(null, null),
                        partitionType,
                        "2000-01-01",
                        true,
                        timeInterval,
                        idleTime,
                        toEpochMillis("2025-03-01"),
                        false);
        assertThat(defaultPatternTrigger.extractDateTime("dt=2000-01-01/")).isEmpty();
        assertThat(defaultPatternTrigger.extractDateTime("dt=20148/"))
                .contains(LocalDate.of(2025, 3, 1).atStartOfDay());

        // 8) composite DATE keys: default marker on an UNUSED DATE key must not block extraction,
        // while default marker on the USED DATE key returns empty
        RowType twoDatePartitionType =
                RowType.of(
                        new DataType[] {DataTypes.DATE(), DataTypes.DATE()},
                        new String[] {"dt", "extra_dt"});
        PartitionMarkDoneTrigger twoDateTrigger =
                new PartitionMarkDoneTrigger(
                        state,
                        extractor,
                        twoDatePartitionType,
                        "2000-01-01",
                        true,
                        timeInterval,
                        idleTime,
                        toEpochMillis("2025-03-01"),
                        false);
        assertThat(twoDateTrigger.extractDateTime("dt=20148/extra_dt=2000-01-01/"))
                .contains(LocalDate.of(2025, 3, 1).atStartOfDay());
        assertThat(twoDateTrigger.extractDateTime("dt=2000-01-01/extra_dt=20148/")).isEmpty();

        // 9) prefix-colliding DATE keys ($dt1 vs dt)
        RowType prefixDatePartitionType =
                RowType.of(
                        new DataType[] {DataTypes.DATE(), DataTypes.DATE()},
                        new String[] {"dt", "dt1"});
        PartitionMarkDoneTrigger prefixDateTrigger =
                new PartitionMarkDoneTrigger(
                        state,
                        new PartitionTimeExtractor("$dt1", "yyyy-MM-dd"),
                        prefixDatePartitionType,
                        "2000-01-01",
                        true,
                        timeInterval,
                        idleTime,
                        toEpochMillis("2025-03-01"),
                        false);
        assertThat(prefixDateTrigger.extractDateTime("dt=2000-01-01/dt1=20148/"))
                .contains(LocalDate.of(2025, 3, 1).atStartOfDay());
        assertThat(prefixDateTrigger.extractDateTime("dt=20148/dt1=2000-01-01/")).isEmpty();

        // 10) URL-escaped parseable default marker (e.g. timestamp default with colons)
        PartitionMarkDoneTrigger escapedDefaultTrigger =
                new PartitionMarkDoneTrigger(
                        state,
                        new PartitionTimeExtractor("$dt", "yyyy-MM-dd HH:mm:ss"),
                        partitionType,
                        "2000-01-01 00:00:00",
                        true,
                        timeInterval,
                        idleTime,
                        toEpochMillis("2025-03-01"),
                        false);
        assertThat(escapedDefaultTrigger.extractDateTime("dt=2000-01-01 00%3A00%3A00/")).isEmpty();

        // 11) negative numeric defaultPartitionName = "-1"
        PartitionMarkDoneTrigger negativeDefaultTrigger =
                new PartitionMarkDoneTrigger(
                        state,
                        extractor,
                        partitionType,
                        "-1",
                        true,
                        timeInterval,
                        idleTime,
                        toEpochMillis("2025-03-01"),
                        false);
        assertThat(negativeDefaultTrigger.extractDateTime("dt=-1/")).isEmpty();
        assertThat(negativeDefaultTrigger.extractDateTime("dt=-2/"))
                .contains(LocalDate.of(1969, 12, 30).atStartOfDay());
        assertThat(negativeDefaultTrigger.extractDateTime("dt=0/"))
                .contains(LocalDate.of(1970, 1, 1).atStartOfDay());
    }

    private long toEpochMillis(String dt) {
        return LocalDateTime.of(LocalDate.parse(dt), LocalTime.MIN)
                .atZone(ZoneId.systemDefault())
                .toInstant()
                .toEpochMilli();
    }
}
