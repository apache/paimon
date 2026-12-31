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

package org.apache.paimon.flink.action.cdc.postgres;

import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.flink.action.cdc.CdcSourceRecord;
import org.apache.paimon.flink.action.cdc.ComputedColumn;
import org.apache.paimon.flink.action.cdc.ComputedColumnUtils;
import org.apache.paimon.flink.action.cdc.TypeMapping;
import org.apache.paimon.flink.sink.cdc.CdcRecordUtils;
import org.apache.paimon.flink.sink.cdc.RichCdcMultiplexRecord;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;

import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.cdc.connectors.postgres.source.config.PostgresSourceOptions;
import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;

/** Unit tests for {@link PostgresRecordParser} field type extraction. */
public class PostgresRecordParserTest {

    /**
     * Verifies that {@code io.debezium.time.Timestamp} (int64, millisecond precision) is mapped to
     * {@code TIMESTAMP(3)}, not {@code BIGINT}.
     *
     * <p>PostgreSQL {@code timestamp(n)} columns with {@code n <= 3} are encoded by Debezium using
     * the {@code io.debezium.time.Timestamp} logical type (epoch-millis int64). The JDBC schema
     * path maps the same columns to {@code TIMESTAMP(n)}, so without this fix the two paths
     * disagree and schema evolution crashes with "Cannot convert field from TIMESTAMP(3) to
     * BIGINT".
     */
    @Test
    public void testTimestampMillisFieldMapsToTimestamp3() throws Exception {
        String json = debeziumJson("io.debezium.time.Timestamp");
        List<RichCdcMultiplexRecord> out = parse(json);

        assertThat(out).isNotEmpty();
        DataField field = findField(out.get(0), "ts_col");
        assertThat(field.type())
                .as("io.debezium.time.Timestamp (int64) must map to TIMESTAMP(3), not BIGINT")
                .isEqualTo(DataTypes.TIMESTAMP(3).nullable());
    }

    /** Verifies that {@code io.debezium.time.MicroTimestamp} (int64) still maps to TIMESTAMP(6). */
    @Test
    public void testMicroTimestampFieldMapsToTimestamp6() throws Exception {
        String json = debeziumJson("io.debezium.time.MicroTimestamp");
        List<RichCdcMultiplexRecord> out = parse(json);

        assertThat(out).isNotEmpty();
        DataField field = findField(out.get(0), "ts_col");
        assertThat(field.type())
                .as("io.debezium.time.MicroTimestamp (int64) must map to TIMESTAMP(6)")
                .isEqualTo(DataTypes.TIMESTAMP(6).nullable());
    }

    /**
     * Verifies that a plain int64 field (no logical type name) still maps to BIGINT — i.e. the fix
     * does not break the default fallthrough.
     */
    @Test
    public void testPlainInt64FieldMapsToBigint() throws Exception {
        String json = debeziumJson(null);
        List<RichCdcMultiplexRecord> out = parse(json);

        assertThat(out).isNotEmpty();
        DataField field = findField(out.get(0), "ts_col");
        assertThat(field.type())
                .as("int64 with no logical type name must remain BIGINT")
                .isEqualTo(DataTypes.BIGINT().nullable());
    }

    /**
     * Verifies that {@code io.debezium.time.Time} (int32, milliseconds-past-midnight) is mapped to
     * {@code TIME(3)}, not {@code INT}.
     *
     * <p>PostgreSQL {@code time(n)} columns with {@code n <= 3} are encoded by Debezium (default
     * adaptive mode) using the {@code io.debezium.time.Time} logical type (int32 millis-of-day).
     * The JDBC schema path maps the same columns to {@code TIME(n)}, so without this fix the two
     * paths disagree and the sync crashes with "Cannot convert field from TIME(3) to INT". This
     * mirrors the int64 {@code Timestamp} fix from PR #8222.
     */
    @Test
    public void testTimeMillisFieldMapsToTime3() throws Exception {
        String json = debeziumJson("int32", "io.debezium.time.Time");
        List<RichCdcMultiplexRecord> out = parse(json);

        assertThat(out).isNotEmpty();
        DataField field = findField(out.get(0), "ts_col");
        assertThat(field.type())
                .as("io.debezium.time.Time (int32) must map to TIME(3), not INT")
                .isEqualTo(DataTypes.TIME(3).nullable());
    }

    /**
     * Verifies that a plain int32 field (no logical type name) still maps to INT — i.e. the fix
     * does not break the default fallthrough.
     */
    @Test
    public void testPlainInt32FieldMapsToInt() throws Exception {
        String json = debeziumJson("int32", null);
        List<RichCdcMultiplexRecord> out = parse(json);

        assertThat(out).isNotEmpty();
        DataField field = findField(out.get(0), "ts_col");
        assertThat(field.type())
                .as("int32 with no logical type name must remain INT")
                .isEqualTo(DataTypes.INT().nullable());
    }

    /**
     * Verifies that {@code io.debezium.time.ZonedTimestamp} (string) is mapped to {@code
     * TIMESTAMP_LTZ(6)} like in the JDBC schema path, not {@code STRING}, and that the server time
     * zone does not change the instant.
     */
    @Test
    public void testZonedTimestampFieldMapsToLocalZonedTimestamp6() throws Exception {
        String instant = "2023-03-23T06:30:05.123456Z";
        RichCdcMultiplexRecord record =
                parse(zonedTimestampJson(instant), TypeMapping.defaultMapping()).get(0);

        assertThat(findField(record, "ts_col").type())
                .isEqualTo(DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6).nullable());
        assertThat(toRow(record).getTimestamp(1, 6))
                .isEqualTo(Timestamp.fromInstant(Instant.parse(instant)));
    }

    /** Verifies that both passes of the hour that is repeated when DST ends keep their instant. */
    @Test
    public void testZonedTimestampFieldInRepeatedHour() throws Exception {
        TimeZone defaultTimeZone = TimeZone.getDefault();
        try {
            // both are 01:30 in New York
            TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"));
            for (String instant :
                    Arrays.asList("2025-11-02T05:30:00.123456Z", "2025-11-02T06:30:00.123456Z")) {
                GenericRow row = toRow(parse(zonedTimestampJson(instant)).get(0));
                assertThat(row.getTimestamp(1, 6))
                        .isEqualTo(Timestamp.fromInstant(Instant.parse(instant)));
            }
        } finally {
            TimeZone.setDefault(defaultTimeZone);
        }
    }

    /** Verifies that computed columns see timestamptz in the server time zone. */
    @Test
    public void testComputedColumnOnZonedTimestampField() throws Exception {
        List<ComputedColumn> computedColumns =
                ComputedColumnUtils.buildComputedColumns(
                        Collections.singletonList("ts_hour=hour(ts_col)"),
                        Collections.singletonList(
                                new DataField(
                                        0, "ts_col", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6))));
        RichCdcMultiplexRecord record =
                parse(
                                zonedTimestampJson("2023-03-23T06:30:05.123456Z"),
                                TypeMapping.defaultMapping(),
                                computedColumns)
                        .get(0);

        assertThat(record.toRichCdcRecord().toCdcRecord().data()).containsEntry("ts_hour", "15");
    }

    /** Verifies that the {@code to-string} mode still shows timestamptz in the server time zone. */
    @Test
    public void testZonedTimestampFieldToString() throws Exception {
        TypeMapping toString = TypeMapping.parse(new String[] {"to-string"});
        RichCdcMultiplexRecord record =
                parse(zonedTimestampJson("2023-03-23T06:30:05.123456Z"), toString).get(0);

        assertThat(findField(record, "ts_col").type()).isEqualTo(DataTypes.STRING());
        assertThat(record.toRichCdcRecord().toCdcRecord().data())
                .containsEntry("ts_col", "2023-03-23 15:30:05.123456");
    }

    // -------------------------------------------------------------------------
    // helpers
    // -------------------------------------------------------------------------

    private List<RichCdcMultiplexRecord> parse(String json) throws Exception {
        return parse(json, TypeMapping.defaultMapping());
    }

    private List<RichCdcMultiplexRecord> parse(String json, TypeMapping typeMapping)
            throws Exception {
        return parse(json, typeMapping, Collections.emptyList());
    }

    private List<RichCdcMultiplexRecord> parse(
            String json, TypeMapping typeMapping, List<ComputedColumn> computedColumns)
            throws Exception {
        Configuration config = new Configuration();
        config.set(PostgresSourceOptions.SERVER_TIME_ZONE, "Asia/Tokyo");
        PostgresRecordParser parser =
                new PostgresRecordParser(
                        config,
                        computedColumns,
                        typeMapping,
                        new org.apache.paimon.flink.action.cdc.CdcMetadataConverter[0]);
        List<RichCdcMultiplexRecord> out = new ArrayList<>();
        parser.flatMap(new CdcSourceRecord(json), new ListCollector<>(out));
        return out;
    }

    private DataField findField(RichCdcMultiplexRecord record, String fieldName) {
        return record.cdcSchema().fields().stream()
                .filter(f -> f.name().equals(fieldName))
                .findFirst()
                .orElseThrow(
                        () ->
                                new AssertionError(
                                        "Field '"
                                                + fieldName
                                                + "' not found in schema: "
                                                + record.cdcSchema().fields()));
    }

    private static GenericRow toRow(RichCdcMultiplexRecord record) {
        return CdcRecordUtils.toGenericRow(
                        record.toRichCdcRecord().toCdcRecord(), record.cdcSchema().fields(), true)
                .get();
    }

    private static String zonedTimestampJson(String value) {
        return debeziumJson("string", "io.debezium.time.ZonedTimestamp")
                .replace("1700000000000", "\"" + value + "\"");
    }

    /**
     * Builds a minimal Debezium PostgreSQL CDC JSON event containing one int64 column {@code
     * ts_col} with the given logical type {@code schemaName} (may be null for a plain int64).
     */
    private static String debeziumJson(String schemaName) {
        return debeziumJson("int64", schemaName);
    }

    /**
     * Builds a minimal Debezium PostgreSQL CDC JSON event containing one column {@code ts_col} of
     * the given primitive {@code type} and logical type {@code schemaName} (may be null for no
     * logical type).
     */
    private static String debeziumJson(String type, String schemaName) {
        String nameField = schemaName == null ? "" : "\"name\":\"" + schemaName + "\",";
        return "{"
                + "\"schema\":{"
                + "  \"type\":\"struct\","
                + "  \"fields\":["
                + "    {"
                + "      \"type\":\"struct\","
                + "      \"optional\":true,"
                + "      \"field\":\"after\","
                + "      \"fields\":["
                + "        {\"type\":\"int32\",\"optional\":false,\"field\":\"id\"},"
                + "        {\"type\":\""
                + type
                + "\",\"optional\":true,"
                + nameField
                + "         \"field\":\"ts_col\"}"
                + "      ]"
                + "    },"
                + "    {"
                + "      \"type\":\"struct\","
                + "      \"optional\":false,"
                + "      \"field\":\"source\","
                + "      \"fields\":[]"
                + "    }"
                + "  ]"
                + "},"
                + "\"payload\":{"
                + "  \"op\":\"r\","
                + "  \"after\":{\"id\":1,\"ts_col\":1700000000000},"
                + "  \"source\":{\"db\":\"testdb\",\"table\":\"test_table\"}"
                + "}"
                + "}";
    }
}
