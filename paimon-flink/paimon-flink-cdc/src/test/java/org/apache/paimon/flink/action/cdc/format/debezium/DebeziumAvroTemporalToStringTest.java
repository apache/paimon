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

package org.apache.paimon.flink.action.cdc.format.debezium;

import org.apache.paimon.flink.action.cdc.CdcSourceRecord;
import org.apache.paimon.flink.action.cdc.TypeMapping;
import org.apache.paimon.flink.sink.cdc.CdcRecord;
import org.apache.paimon.flink.sink.cdc.CdcRecordUtils;
import org.apache.paimon.flink.sink.cdc.RichCdcMultiplexRecord;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;

import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.functions.util.ListCollector;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end tests for the {@code date-to-string} / {@code timestamp-to-string} options: avro
 * record -> {@link DebeziumAvroRecordParser} -> {@link CdcRecordUtils#toGenericRow}.
 */
public class DebeziumAvroTemporalToStringTest {

    @Test
    public void testTemporalToStringThroughParserAndSink() throws Exception {
        TypeMapping typeMapping =
                TypeMapping.parse(new String[] {"date-to-string", "timestamp-to-string"});

        DebeziumAvroRecordParser parser =
                new DebeziumAvroRecordParser(typeMapping, Collections.emptyList());
        List<RichCdcMultiplexRecord> records = new ArrayList<>();
        parser.flatMap(
                new CdcSourceRecord("test-topic", null, createEnvelope(true, false)),
                new ListCollector<>(records));

        assertThat(records).hasSize(1);
        RichCdcMultiplexRecord richRecord = records.get(0);
        List<DataField> fields = richRecord.cdcSchema().fields();

        assertThat(typeOf(fields, "id")).isEqualTo(DataTypes.INT());
        // numeric measures keep their original type
        assertThat(typeOf(fields, "qty")).isEqualTo(DataTypes.INT());
        assertThat(typeOf(fields, "d")).isEqualTo(DataTypes.STRING());
        assertThat(typeOf(fields, "ts")).isEqualTo(DataTypes.STRING());
        assertThat(typeOf(fields, "dates"))
                .isEqualTo(DataTypes.ARRAY(DataTypes.STRING().copy(true)));

        CdcRecord cdcRecord = richRecord.toRichCdcRecord().toCdcRecord();
        assertThat(cdcRecord.data())
                .containsEntry("d", "2023-01-01")
                .containsEntry("ts", "2023-01-01 00:00:00.000")
                .containsEntry("dates", "[\"2023-01-01\",null]");

        assertThat(CdcRecordUtils.toGenericRow(cdcRecord, fields, true))
                .hasValueSatisfying(
                        row -> {
                            assertThat(row.getInt(nameIndex(fields, "id"))).isEqualTo(1);
                            assertThat(row.getInt(nameIndex(fields, "qty"))).isEqualTo(123);
                            assertThat(row.getString(nameIndex(fields, "d")).toString())
                                    .isEqualTo("2023-01-01");
                            assertThat(row.getString(nameIndex(fields, "ts")).toString())
                                    .isEqualTo("2023-01-01 00:00:00.000");
                        });
    }

    @Test
    public void testDefaultMappingKeepsPreviousBehavior() throws Exception {
        // reproduce the case reported in review: an avro int annotated as date, with
        // connect.parameters carrying only the column name, is still mapped to INT
        DebeziumAvroRecordParser parser =
                new DebeziumAvroRecordParser(TypeMapping.defaultMapping(), Collections.emptyList());
        List<RichCdcMultiplexRecord> records = new ArrayList<>();
        parser.flatMap(
                new CdcSourceRecord("test-topic", null, createEnvelope(false, true)),
                new ListCollector<>(records));

        RichCdcMultiplexRecord richRecord = records.get(0);
        List<DataField> fields = richRecord.cdcSchema().fields();

        assertThat(typeOf(fields, "qty")).isEqualTo(DataTypes.INT());
        assertThat(typeOf(fields, "d")).isEqualTo(DataTypes.INT());
        assertThat(typeOf(fields, "ts")).isEqualTo(DataTypes.TIMESTAMP_MILLIS());

        CdcRecord cdcRecord = richRecord.toRichCdcRecord().toCdcRecord();
        // raw values must still be convertible, otherwise the sink would skip the row
        assertThat(CdcRecordUtils.toGenericRow(cdcRecord, fields, true))
                .hasValueSatisfying(
                        row -> {
                            assertThat(row.getInt(nameIndex(fields, "qty"))).isEqualTo(123);
                            assertThat(row.getInt(nameIndex(fields, "d"))).isEqualTo(19358);
                        });
    }

    @Test
    public void testTopLevelColumnNameOnlyKeepsExistingBehavior() throws Exception {
        TypeMapping typeMapping =
                TypeMapping.parse(new String[] {"date-to-string", "timestamp-to-string"});
        DebeziumAvroRecordParser parser =
                new DebeziumAvroRecordParser(typeMapping, Collections.emptyList());
        List<RichCdcMultiplexRecord> records = new ArrayList<>();
        parser.flatMap(
                new CdcSourceRecord("test-topic", null, createEnvelope(false, true)),
                new ListCollector<>(records));

        RichCdcMultiplexRecord richRecord = records.get(0);
        List<DataField> fields = richRecord.cdcSchema().fields();
        // connect.parameters only carries the column name, so the field is still inferred as INT
        assertThat(typeOf(fields, "d")).isEqualTo(DataTypes.INT());
        assertThat(richRecord.toRichCdcRecord().toCdcRecord().data()).containsEntry("d", "19358");
    }

    private static GenericRecord createEnvelope(
            boolean includeDateArray, boolean withColumnNameParameters) {
        // keep the top-level date schema separate from the array element schema, because only the
        // array element carries the debezium column metadata in the reported case
        Schema topLevelDateSchema = LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT));
        Schema arrayElementDateSchema =
                LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT));
        Map<String, String> columnNameParameters = new HashMap<>();
        columnNameParameters.put("__debezium.source.column.name", "d");
        if (withColumnNameParameters) {
            topLevelDateSchema.addProp("connect.parameters", columnNameParameters);
        }
        if (includeDateArray) {
            arrayElementDateSchema.addProp("connect.parameters", columnNameParameters);
        }

        Schema timestampSchema =
                LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG));
        Schema nullableDate =
                Schema.createUnion(
                        Arrays.asList(Schema.create(Schema.Type.NULL), topLevelDateSchema));
        Schema nullableTimestamp =
                Schema.createUnion(Arrays.asList(Schema.create(Schema.Type.NULL), timestampSchema));
        Schema dateArray =
                Schema.createArray(
                        Schema.createUnion(
                                Arrays.asList(
                                        Schema.create(Schema.Type.NULL), arrayElementDateSchema)));

        List<Schema.Field> afterFields = new ArrayList<>();
        afterFields.add(new Schema.Field("id", Schema.create(Schema.Type.INT), null, null));
        afterFields.add(new Schema.Field("qty", Schema.create(Schema.Type.INT), null, null));
        afterFields.add(new Schema.Field("d", nullableDate, null, null));
        afterFields.add(new Schema.Field("ts", nullableTimestamp, null, null));
        if (includeDateArray) {
            afterFields.add(new Schema.Field("dates", dateArray, null, null));
        }

        Schema after = Schema.createRecord("After", null, "test", false);
        after.setFields(afterFields);

        Schema source = Schema.createRecord("Source", null, "test", false);
        source.setFields(
                Arrays.asList(
                        new Schema.Field("db", Schema.create(Schema.Type.STRING), null, null),
                        new Schema.Field("table", Schema.create(Schema.Type.STRING), null, null)));

        Schema envelope = Schema.createRecord("Envelope", null, "test", false);
        envelope.setFields(
                Arrays.asList(
                        new Schema.Field("op", Schema.create(Schema.Type.STRING), null, null),
                        new Schema.Field(
                                "after",
                                Schema.createUnion(
                                        Arrays.asList(Schema.create(Schema.Type.NULL), after)),
                                null,
                                null),
                        new Schema.Field("source", source, null, null)));

        GenericRecord afterRecord = new GenericData.Record(after);
        afterRecord.put("id", 1);
        afterRecord.put("qty", 123);
        afterRecord.put("d", 19358);
        afterRecord.put("ts", 1672531200000L);
        if (includeDateArray) {
            afterRecord.put(
                    "dates", new GenericData.Array<>(dateArray, Arrays.asList(19358, null)));
        }

        GenericRecord sourceRecord = new GenericData.Record(source);
        sourceRecord.put("db", "testdb");
        sourceRecord.put("table", "test_table");

        GenericRecord envelopeRecord = new GenericData.Record(envelope);
        envelopeRecord.put("op", "c");
        envelopeRecord.put("after", afterRecord);
        envelopeRecord.put("source", sourceRecord);
        return envelopeRecord;
    }

    private static DataType typeOf(List<DataField> fields, String name) {
        return fields.stream()
                .filter(field -> field.name().equals(name))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Field not found: " + name))
                .type();
    }

    private static int nameIndex(List<DataField> fields, String name) {
        List<String> names = fields.stream().map(DataField::name).collect(Collectors.toList());
        int index = names.indexOf(name);
        assertThat(index).isGreaterThanOrEqualTo(0);
        return index;
    }
}
