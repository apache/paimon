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

package org.apache.paimon.flink.action.cdc;

import org.apache.paimon.flink.action.cdc.format.AbstractRecordParser;
import org.apache.paimon.flink.action.cdc.format.canal.CanalRecordParser;
import org.apache.paimon.flink.action.cdc.format.debezium.DebeziumJsonRecordParser;
import org.apache.paimon.flink.action.cdc.format.json.JsonRecordParser;
import org.apache.paimon.flink.sink.cdc.RichCdcMultiplexRecord;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.JsonSerdeUtil;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import org.apache.flink.api.common.functions.util.ListCollector;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A computed column of a database synchronization may reference a field of the synchronized table.
 * The record parsers resolve such a reference from the fields carried by each table's record.
 */
class KafkaComputedColumnOnSourceFieldTest {

    @ParameterizedTest
    @ValueSource(strings = {"json", "canal-json", "debezium-json"})
    void testComputedColumnReferencesSourceField(String format) {
        AbstractRecordParser parser =
                createParser(
                        format,
                        Arrays.asList(
                                "dt=date_format(create_time,yyyy-MM-dd)", "yr=substring(dt,0,4)"));

        List<RichCdcMultiplexRecord> records = new ArrayList<>();
        parser.flatMap(record(format), new ListCollector<>(records));

        assertThat(records).hasSize(1);
        assertThat(records.get(0).cdcSchema().fields())
                .extracting(DataField::name)
                .containsExactly("id", "create_time", "dt", "yr");
        assertThat(records.get(0).toRichCdcRecord().toCdcRecord().data())
                .containsEntry("dt", "2024-12-30")
                .containsEntry("yr", "2024");
    }

    @ParameterizedTest
    @ValueSource(strings = {"json", "canal-json", "debezium-json"})
    void testMissingReferencedFieldFailsWithAvailableFields(String format) {
        AbstractRecordParser parser =
                createParser(
                        format,
                        Collections.singletonList("dt=date_format(create_time,yyyy-MM-dd)"));

        List<RichCdcMultiplexRecord> records = new ArrayList<>();
        assertThatThrownBy(() -> parser.flatMap(record(format, "id"), new ListCollector<>(records)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Computed column 'dt'")
                .hasMessageContaining("create_time")
                .hasMessageContaining("id");
    }

    @Test
    void testComputedColumnKeepsTypeOfReplacedSourceField() {
        AbstractRecordParser parser =
                createParser(
                        "canal-json", Collections.singletonList("dt=date_format(a1,yyyyMMdd)"));

        List<RichCdcMultiplexRecord> records = new ArrayList<>();
        parser.flatMap(
                recordFromJson(
                        "{\"type\":\"INSERT\",\"table\":\"orders\",\"mysqlType\":"
                                + "{\"id\":\"int\",\"a1\":\"varchar(255)\",\"dt\":\"bigint\"},"
                                + "\"data\":[{\"id\":1,\"a1\":\"2024-12-30 10:00:00.000\","
                                + "\"dt\":9999999999}]}"),
                new ListCollector<>(records));

        assertThat(records).hasSize(1);
        assertThat(records.get(0).cdcSchema().fields())
                .extracting(DataField::name)
                .containsExactly("id", "a1", "dt");
        // The computed value replaces the source field, its type stays BIGINT.
        assertThat(records.get(0).cdcSchema().fields().get(2).type()).isEqualTo(DataTypes.BIGINT());
        assertThat(records.get(0).toRichCdcRecord().toCdcRecord().data())
                .containsEntry("dt", "20241230");
    }

    @Test
    void testComputedValueNotConvertibleToReplacedSourceFieldType() {
        AbstractRecordParser parser =
                createParser(
                        "canal-json", Collections.singletonList("dt=date_format(a1,yyyy-MM-dd)"));

        List<RichCdcMultiplexRecord> records = new ArrayList<>();
        assertThatThrownBy(
                        () ->
                                parser.flatMap(
                                        recordFromJson(
                                                "{\"type\":\"INSERT\",\"table\":\"orders\","
                                                        + "\"mysqlType\":{\"id\":\"int\","
                                                        + "\"a1\":\"varchar(255)\","
                                                        + "\"dt\":\"bigint\"},"
                                                        + "\"data\":[{\"id\":1,"
                                                        + "\"a1\":\"2024-12-30 10:00:00.000\","
                                                        + "\"dt\":9999999999}]}"),
                                        new ListCollector<>(records)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Computed column 'dt'")
                .hasMessageContaining("2024-12-30")
                .hasMessageContaining("BIGINT");
    }

    @Test
    void testExcludedTableIsNotResolved() {
        AbstractRecordParser parser =
                createParser(
                        "canal-json",
                        Collections.singletonList("dt=date_format(create_time,yyyy-MM-dd)"),
                        new ComputedColumnResolver.SourceTableFilter(".*", null, "orders", null));

        List<RichCdcMultiplexRecord> records = new ArrayList<>();
        parser.flatMap(
                recordFromJson(
                        "{\"type\":\"INSERT\",\"database\":\"shop\",\"table\":\"customers\","
                                + "\"data\":[{\"id\":1}]}"),
                new ListCollector<>(records));

        // The record of a table which the action discards must not fail the job.
        assertThat(records).hasSize(1);
        assertThat(records.get(0).cdcSchema().fields())
                .extracting(DataField::name)
                .containsExactly("id");

        records.clear();
        parser.flatMap(
                recordFromJson(
                        "{\"type\":\"INSERT\",\"database\":\"shop\",\"table\":\"orders\","
                                + "\"data\":[{\"create_time\":\"2024-12-30 10:00:00.000\"}]}"),
                new ListCollector<>(records));
        assertThat(records.get(0).toRichCdcRecord().toCdcRecord().data())
                .containsEntry("dt", "2024-12-30");
    }

    @Test
    void testMultiplexedDatabasesResolveIndependently() {
        AbstractRecordParser parser =
                createParser(
                        "canal-json",
                        Collections.singletonList("dt=date_format(create_time,yyyy-MM-dd)"));
        List<RichCdcMultiplexRecord> records = new ArrayList<>();

        parser.flatMap(
                recordFromJson(
                        "{\"type\":\"INSERT\",\"database\":\"shop_a\",\"table\":\"orders\","
                                + "\"data\":[{\"create_time\":\"2024-12-30 10:00:00.000\"}]}"),
                new ListCollector<>(records));
        assertThat(records.get(0).toRichCdcRecord().toCdcRecord().data())
                .containsEntry("dt", "2024-12-30");

        // The same table name of another database must resolve its own fields.
        assertThatThrownBy(
                        () ->
                                parser.flatMap(
                                        recordFromJson(
                                                "{\"type\":\"INSERT\",\"database\":\"shop_b\","
                                                        + "\"table\":\"orders\","
                                                        + "\"data\":[{\"id\":1}]}"),
                                        new ListCollector<>(records)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("table 'shop_b.orders'");
    }

    private static CdcSourceRecord recordFromJson(String value) {
        JsonNode json = JsonSerdeUtil.fromJson(value, JsonNode.class);
        return new CdcSourceRecord("test-topic", null, json);
    }

    private static AbstractRecordParser createParser(
            String format, List<String> computedColumnArgs) {
        return createParser(format, computedColumnArgs, null);
    }

    private static AbstractRecordParser createParser(
            String format,
            List<String> computedColumnArgs,
            ComputedColumnResolver.SourceTableFilter sourceTableFilter) {
        AbstractRecordParser parser;
        TypeMapping mapping = TypeMapping.defaultMapping();
        switch (format) {
            case "json":
                parser = new JsonRecordParser(mapping, Collections.emptyList());
                break;
            case "canal-json":
                parser = new CanalRecordParser(mapping, Collections.emptyList());
                break;
            case "debezium-json":
                parser = new DebeziumJsonRecordParser(mapping, Collections.emptyList());
                break;
            default:
                throw new IllegalArgumentException(format);
        }
        return parser.withComputedColumnResolver(
                new ComputedColumnResolver(
                        computedColumnArgs, new CdcMetadataConverter[0], true, sourceTableFilter));
    }

    private static CdcSourceRecord record(String format) {
        return record(format, "id", "create_time");
    }

    private static CdcSourceRecord record(String format, String... fieldNames) {
        StringBuilder fields = new StringBuilder();
        for (String fieldName : fieldNames) {
            if (fields.length() > 0) {
                fields.append(",");
            }
            fields.append(String.format("\"%s\":\"%s\"", fieldName, valueOf(fieldName)));
        }
        String row = "{" + fields + "}";
        String value;
        switch (format) {
            case "json":
                value = row;
                break;
            case "canal-json":
                value = "{\"type\":\"INSERT\",\"table\":\"orders\",\"data\":[" + row + "]}";
                break;
            case "debezium-json":
                value =
                        "{\"op\":\"c\",\"after\":"
                                + row
                                + ",\"source\":{\"db\":\"shop\",\"table\":\"orders\"}}";
                break;
            default:
                throw new IllegalArgumentException(format);
        }
        JsonNode json = JsonSerdeUtil.fromJson(value, JsonNode.class);
        return new CdcSourceRecord("test-topic", null, json);
    }

    private static String valueOf(String fieldName) {
        return fieldName.equals("create_time") ? "2024-12-30 10:00:00.000" : "1";
    }
}
