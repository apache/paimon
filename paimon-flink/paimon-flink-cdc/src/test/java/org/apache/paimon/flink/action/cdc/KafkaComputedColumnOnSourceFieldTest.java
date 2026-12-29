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
import org.apache.flink.util.InstantiationUtil;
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

    @Test
    void testCaseInsensitiveComputedColumnReplacesSourceField() {
        AbstractRecordParser parser =
                createParser(
                        "canal-json",
                        Collections.singletonList("dt=date_format(a1,yyyyMMdd)"),
                        null,
                        false);

        List<RichCdcMultiplexRecord> records = new ArrayList<>();
        parser.flatMap(
                recordFromJson(
                        "{\"type\":\"INSERT\",\"database\":\"shop\",\"table\":\"orders\","
                                + "\"mysqlType\":{\"id\":\"int\",\"a1\":\"varchar(255)\","
                                + "\"DT\":\"bigint\"},"
                                + "\"data\":[{\"id\":1,\"a1\":\"2024-12-30 10:00:00.000\","
                                + "\"DT\":9999999999}]}"),
                new ListCollector<>(records));

        // The case insensitive field keeps its name and type, no second column appears.
        assertThat(records.get(0).cdcSchema().fields())
                .extracting(DataField::name)
                .containsExactly("id", "a1", "DT");
        assertThat(records.get(0).cdcSchema().fields().get(2).type()).isEqualTo(DataTypes.BIGINT());
        assertThat(records.get(0).toRichCdcRecord().toCdcRecord().data())
                .containsEntry("DT", "20241230")
                .doesNotContainKey("dt");
    }

    @Test
    void testStatefulParserIsSerializable() throws Exception {
        List<RichCdcMultiplexRecord> records = new ArrayList<>();
        InstantiationUtil.clone(
                        statefulParser(resolverOf("dt=date_format(create_time,yyyy-MM-dd)")))
                .flatMap(recordFromJson(CANAL_ORDERS_RECORD), new ListCollector<>(records));

        assertThat(records.get(0).toRichCdcRecord().toCdcRecord().data())
                .containsEntry("dt", "2024-12-30");
    }

    @Test
    void testCheckpointedFieldsResolveSparseRecordAfterRestart() throws Exception {
        ComputedColumnResolver resolver = resolverOf("dt=date_format(create_time,yyyy-MM-dd)");
        statefulParser(resolver)
                .flatMap(
                        recordFromJson(CANAL_ORDERS_RECORD),
                        new ListCollector<>(new ArrayList<>()));

        // A parser which restarts resumes with the fields checkpointed before the restart.
        ComputedColumnResolver restored = resolverOf("dt=date_format(create_time,yyyy-MM-dd)");
        restored.restore(resolver.snapshot());
        List<RichCdcMultiplexRecord> sparseRecords = new ArrayList<>();
        statefulParser(restored)
                .flatMap(
                        recordFromJson(CANAL_SPARSE_ORDERS_RECORD),
                        new ListCollector<>(sparseRecords));

        assertThat(sparseRecords.get(0).toRichCdcRecord().toCdcRecord().data())
                .containsEntry("id", "2")
                .containsEntry("dt", null);
    }

    private static ComputedColumnResolver resolverOf(String... computedColumnArgs) {
        return new ComputedColumnResolver(
                Arrays.asList(computedColumnArgs), new CdcMetadataConverter[0], true);
    }

    private static ComputedColumnsStatefulParser statefulParser(ComputedColumnResolver resolver) {
        AbstractRecordParser parser =
                new CanalRecordParser(TypeMapping.defaultMapping(), Collections.emptyList())
                        .withComputedColumnResolver(resolver);
        return new ComputedColumnsStatefulParser(parser, resolver);
    }

    private static final String CANAL_ORDERS_RECORD =
            "{\"type\":\"INSERT\",\"database\":\"shop\",\"table\":\"orders\","
                    + "\"data\":[{\"id\":1,\"create_time\":\"2024-12-30 10:00:00.000\"}]}";

    private static final String CANAL_SPARSE_ORDERS_RECORD =
            "{\"type\":\"INSERT\",\"database\":\"shop\",\"table\":\"orders\","
                    + "\"data\":[{\"id\":2}]}";

    @Test
    void testCaseInsensitiveFieldHistoryUsesTypeOfLatestRecord() {
        AbstractRecordParser parser =
                createParser(
                        "canal-json",
                        Collections.singletonList("prefix=truncate(num,2)"),
                        null,
                        false);

        List<RichCdcMultiplexRecord> records = new ArrayList<>();
        parser.flatMap(
                recordFromJson(
                        "{\"type\":\"INSERT\",\"database\":\"shop\",\"table\":\"orders\","
                                + "\"mysqlType\":{\"NUM\":\"varchar(64)\"},"
                                + "\"data\":[{\"NUM\":\"12345\"}]}"),
                new ListCollector<>(records));
        parser.flatMap(
                recordFromJson(
                        "{\"type\":\"INSERT\",\"database\":\"shop\",\"table\":\"orders\","
                                + "\"mysqlType\":{\"num\":\"int\"},\"data\":[{\"num\":12345}]}"),
                new ListCollector<>(records));
        assertThat(records.get(1).toRichCdcRecord().toCdcRecord().data())
                .containsEntry("prefix", "12344");

        records.clear();
        parser.flatMap(
                recordFromJson(
                        "{\"type\":\"INSERT\",\"database\":\"shop\",\"table\":\"orders\","
                                + "\"mysqlType\":{\"NUM\":\"varchar(64)\"},"
                                + "\"data\":[{\"NUM\":\"12345\"}]}"),
                new ListCollector<>(records));

        // NUM and num are one field: the latest record restores the VARCHAR type.
        assertThat(records.get(0).toRichCdcRecord().toCdcRecord().data())
                .containsEntry("prefix", "12");
    }

    @Test
    void testSparseRecordKeepsTypeOfRecomputedField() {
        AbstractRecordParser parser =
                createParser("canal-json", Collections.singletonList("dt=substring(a1,0,3)"));
        List<RichCdcMultiplexRecord> records = new ArrayList<>();
        parser.flatMap(
                recordFromJson(
                        "{\"type\":\"INSERT\",\"database\":\"shop\",\"table\":\"orders\","
                                + "\"mysqlType\":{\"id\":\"int\",\"a1\":\"varchar(255)\","
                                + "\"dt\":\"bigint\"},"
                                + "\"data\":[{\"id\":1,\"a1\":\"123\",\"dt\":30}]}"),
                new ListCollector<>(records));
        assertThat(records.get(0).cdcSchema().fields().get(2).type()).isEqualTo(DataTypes.BIGINT());

        // The record omits the recomputed field, the type resolved earlier still applies.
        records.clear();
        parser.flatMap(
                recordFromJson(
                        "{\"type\":\"INSERT\",\"database\":\"shop\",\"table\":\"orders\","
                                + "\"data\":[{\"id\":2,\"a1\":\"456\"}]}"),
                new ListCollector<>(records));
        assertThat(records.get(0).cdcSchema().fields())
                .extracting(DataField::name)
                .containsExactly("id", "a1", "dt");
        assertThat(records.get(0).cdcSchema().fields().get(2).type()).isEqualTo(DataTypes.BIGINT());
        assertThat(records.get(0).toRichCdcRecord().toCdcRecord().data())
                .containsEntry("dt", "456");

        // A value which cannot be converted to the known type fails while parsing.
        assertThatThrownBy(
                        () ->
                                parser.flatMap(
                                        recordFromJson(
                                                "{\"type\":\"INSERT\",\"database\":\"shop\","
                                                        + "\"table\":\"orders\","
                                                        + "\"data\":[{\"id\":3,\"a1\":\"abc\"}]}"),
                                        new ListCollector<>(records)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Computed column 'dt'")
                .hasMessageContaining("BIGINT");
    }

    private static CdcSourceRecord recordFromJson(String value) {
        JsonNode json = JsonSerdeUtil.fromJson(value, JsonNode.class);
        return new CdcSourceRecord("test-topic", null, json);
    }

    private static AbstractRecordParser createParser(
            String format, List<String> computedColumnArgs) {
        return createParser(format, computedColumnArgs, null, true);
    }

    private static AbstractRecordParser createParser(
            String format,
            List<String> computedColumnArgs,
            ComputedColumnResolver.SourceTableFilter sourceTableFilter) {
        return createParser(format, computedColumnArgs, sourceTableFilter, true);
    }

    private static AbstractRecordParser createParser(
            String format,
            List<String> computedColumnArgs,
            ComputedColumnResolver.SourceTableFilter sourceTableFilter,
            boolean caseSensitive) {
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
                        computedColumnArgs,
                        new CdcMetadataConverter[0],
                        caseSensitive,
                        sourceTableFilter));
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
