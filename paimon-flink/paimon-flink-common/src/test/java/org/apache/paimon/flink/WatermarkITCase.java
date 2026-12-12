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

package org.apache.paimon.flink;

import org.apache.paimon.Snapshot;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.utils.BlockingIterator;

import org.apache.flink.core.execution.JobClient;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.concurrent.TimeUnit;

import static org.apache.paimon.utils.CommonTestUtils.waitUtil;
import static org.assertj.core.api.Assertions.assertThat;

/** SQL ITCase for watermark definition. */
public class WatermarkITCase extends CatalogITCaseBase {

    @Override
    protected int defaultParallelism() {
        return 1;
    }

    @Test
    public void testWatermark() throws Exception {
        innerTestWatermark();
    }

    @ParameterizedTest
    @CsvSource({"TIMESTAMP(3), UTC, +00:00", "TIMESTAMP_LTZ(3), Asia/Shanghai, +08:00"})
    void testPartitionMarkDone(String rowtimeType, String partitionTimeZone, String watermarkOffset)
            throws Exception {
        ZoneId shanghai = ZoneId.of("Asia/Shanghai");
        tEnv.getConfig().setLocalTimeZone(shanghai);
        sEnv.getConfig().setLocalTimeZone(shanghai);
        sql(
                "CREATE TABLE events (ts %s, WATERMARK FOR ts AS ts - INTERVAL '1' HOUR) "
                        + "WITH ('continuous.discovery-interval' = '100 ms')",
                rowtimeType);
        sql(
                "CREATE TABLE hourly (ts %s, pt STRING) PARTITIONED BY (pt) WITH ("
                        + "'partition.mark-done-action.mode' = 'watermark', "
                        + "'partition.mark-done-action' = 'success-file', "
                        + "'partition.mark-done-action.time-zone' = '%s', "
                        + "'partition.timestamp-formatter' = 'yyyy-MM-dd HH', "
                        + "'partition.time-interval' = '1 h', "
                        + "'partition.idle-time-to-done' = '15 min')",
                rowtimeType, partitionTimeZone);

        sql(
                "INSERT INTO events VALUES (CAST(TIMESTAMP '2025-03-01 10:50:00' AS %1$s)), "
                        + "(CAST(TIMESTAMP '2025-03-01 11:00:00' AS %1$s))",
                rowtimeType);
        JobClient job =
                sEnv.executeSql(
                                "INSERT INTO hourly SELECT ts, DATE_FORMAT(ts, 'yyyy-MM-dd HH') "
                                        + "FROM events")
                        .getJobClient()
                        .get();
        try {
            ZoneOffset offset = ZoneOffset.of(watermarkOffset);
            waitForCommittedWatermark(2, "2025-03-01T10:00:00", offset);

            sql(
                    "INSERT INTO events VALUES (CAST(TIMESTAMP '2025-03-01 12:20:00' AS %s))",
                    rowtimeType);
            waitForCommittedWatermark(3, "2025-03-01T11:20:00", offset);

            // Committing another row ensures the previous commit finished marking partitions.
            sql(
                    "INSERT INTO events VALUES (CAST(TIMESTAMP '2025-03-01 12:21:00' AS %s))",
                    rowtimeType);
            waitForCommittedWatermark(4, "2025-03-01T11:21:00", offset);

            Path tablePath = getTableDirectory("hourly");
            LocalFileIO fileIO = LocalFileIO.create();
            assertThat(fileIO.exists(new Path(tablePath, "pt=2025-03-01 10/_SUCCESS"))).isTrue();
            assertThat(fileIO.exists(new Path(tablePath, "pt=2025-03-01 11"))).isTrue();
            assertThat(fileIO.exists(new Path(tablePath, "pt=2025-03-01 11/_SUCCESS"))).isFalse();
        } finally {
            job.cancel().get(30, TimeUnit.SECONDS);
        }
    }

    private void waitForCommittedWatermark(long records, String watermark, ZoneOffset offset)
            throws Exception {
        Long expectedWatermark = LocalDateTime.parse(watermark).toInstant(offset).toEpochMilli();
        waitUtil(
                () -> {
                    Snapshot snapshot = findLatestSnapshot("hourly");
                    return snapshot != null
                            && snapshot.totalRecordCount() == records
                            && expectedWatermark.equals(snapshot.watermark());
                },
                Duration.ofSeconds(30),
                Duration.ofMillis(100),
                "Expected a snapshot with "
                        + records
                        + " records and watermark "
                        + expectedWatermark);
    }

    @Test
    public void testAuditLogWatermark() throws Exception {
        String[] options =
                new String[] {
                    "'scan.watermark.idle-timeout'='1s'",
                    "'scan.watermark.alignment.group'='group'",
                    "'scan.watermark.alignment.update-interval'='2s'",
                    "'scan.watermark.alignment.max-drift'='1s'"
                };
        sql(
                "CREATE TABLE T (f0 INT, ts TIMESTAMP(3), WATERMARK FOR ts AS ts) WITH ("
                        + String.join(",", options)
                        + ")");

        BlockingIterator<Row, Row> select =
                BlockingIterator.of(
                        streamSqlIter(
                                "SELECT window_start, window_end, SUM(f0) FROM TABLE("
                                        + "TUMBLE(TABLE T$audit_log, DESCRIPTOR(ts), INTERVAL '10' MINUTES))\n"
                                        + "  GROUP BY window_start, window_end;"));

        sql("INSERT INTO T VALUES (1, TIMESTAMP '2023-02-02 12:00:00')");
        sql("INSERT INTO T VALUES (1, TIMESTAMP '2023-02-02 12:10:05')");

        assertThat(select.collect(1))
                .containsExactlyInAnyOrder(
                        Row.of(
                                LocalDateTime.parse("2023-02-02T12:00"),
                                LocalDateTime.parse("2023-02-02T12:10"),
                                1));
        select.close();
    }

    @Disabled // TODO unstable alignment may block watermark generation
    @Test
    public void testWatermarkAlignment() throws Exception {
        innerTestWatermark(
                "'scan.watermark.idle-timeout'='1s'",
                "'scan.watermark.alignment.group'='group'",
                "'scan.watermark.alignment.update-interval'='2s'",
                "'scan.watermark.alignment.max-drift'='1s'");
    }

    private void innerTestWatermark(String... options) throws Exception {
        sql(
                "CREATE TABLE T (f0 INT, ts TIMESTAMP(3), WATERMARK FOR ts AS ts) WITH ("
                        + String.join(",", options)
                        + ")");

        BlockingIterator<Row, Row> select =
                BlockingIterator.of(
                        streamSqlIter(
                                "SELECT window_start, window_end, SUM(f0) FROM TABLE("
                                        + "TUMBLE(TABLE T, DESCRIPTOR(ts), INTERVAL '10' MINUTES))\n"
                                        + "  GROUP BY window_start, window_end;"));

        sql("INSERT INTO T VALUES (1, TIMESTAMP '2023-02-02 12:00:00')");
        sql("INSERT INTO T VALUES (1, TIMESTAMP '2023-02-02 12:10:01')");

        assertThat(select.collect(1))
                .containsExactlyInAnyOrder(
                        Row.of(
                                LocalDateTime.parse("2023-02-02T12:00"),
                                LocalDateTime.parse("2023-02-02T12:10"),
                                1));
        select.close();
    }
}
