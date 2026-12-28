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

package org.apache.paimon.flink.action.cdc.format.canal;

import org.apache.paimon.data.GenericRow;
import org.apache.paimon.flink.action.cdc.CdcSourceRecord;
import org.apache.paimon.flink.action.cdc.TypeMapping;
import org.apache.paimon.flink.sink.cdc.CdcRecord;
import org.apache.paimon.flink.sink.cdc.CdcRecordUtils;
import org.apache.paimon.flink.sink.cdc.RichCdcMultiplexRecord;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** Unit tests for {@link CanalRecordParser}. */
public class CanalRecordParserTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final byte[] NON_ASCII_BYTES = {(byte) 0xff, 0x00, (byte) 0x80, 0x41};

    @Test
    public void testEnumWithTrailingEmptyMember() {
        ObjectNode root = canalJson("INSERT");
        ((ObjectNode) root.get("mysqlType")).put("status", "enum('ready','')");
        root.withArray("data").addObject().put("id", "1").put("status", "1");
        root.withArray("data").addObject().put("id", "2").put("status", "2");

        assertThat(parse(root, TypeMapping.defaultMapping()))
                .extracting(record -> record.toRichCdcRecord().toCdcRecord().data().get("status"))
                .containsExactly("ready", "");
    }

    /**
     * A Canal {@code UPDATE} event may carry two equal row images in one batch (natural for a table
     * without a primary key, or a bulk update that sets several rows to the same values). The old
     * positional pairing was built with {@code Collectors.toMap} keyed by the row node, so equal
     * images collided and the parser threw {@code IllegalStateException: Duplicate key}. Pairing by
     * position must instead emit a DELETE + INSERT for every row.
     */
    @Test
    public void testUpdateWithDuplicateRowImagesPairsByPosition() throws Exception {
        String json =
                "{"
                        + "\"database\":\"test_db\",\"table\":\"test_table\","
                        + "\"pkNames\":[\"id\"],\"isDdl\":false,\"type\":\"UPDATE\","
                        + "\"mysqlType\":{\"id\":\"int\",\"name\":\"varchar(20)\"},"
                        + "\"data\":[{\"id\":\"1\",\"name\":\"x\"},{\"id\":\"1\",\"name\":\"x\"}],"
                        + "\"old\":[{\"name\":\"a\"},{\"name\":\"b\"}]"
                        + "}";

        CanalRecordParser parser =
                new CanalRecordParser(TypeMapping.defaultMapping(), Collections.emptyList());
        JsonNode rootNode = new ObjectMapper().readValue(json, JsonNode.class);
        CdcSourceRecord cdcRecord = new CdcSourceRecord(rootNode);
        parser.buildSchema(cdcRecord);

        List<RichCdcMultiplexRecord> records = parser.extractRecords();

        // Two updated rows, each emits a DELETE (old image) + an INSERT (new image).
        assertThat(records).hasSize(4);
        assertThat(
                        records.stream()
                                .filter(
                                        r ->
                                                r.toRichCdcRecord().toCdcRecord().kind()
                                                        == RowKind.DELETE)
                                .count())
                .isEqualTo(2);
        assertThat(
                        records.stream()
                                .filter(
                                        r ->
                                                r.toRichCdcRecord().toCdcRecord().kind()
                                                        == RowKind.INSERT)
                                .count())
                .isEqualTo(2);
    }

    @Test
    public void testBinaryValuesPreserveOriginalBytes() throws Exception {
        ObjectNode root = canalJson("INSERT");
        ObjectNode mysqlType = (ObjectNode) root.get("mysqlType");
        mysqlType.put("b", "binary(4)").put("vb", "varbinary(255)").put("bl", "blob");
        mysqlType.put("ascii", "blob").put("nul", "blob");
        ObjectNode data = root.withArray("data").addObject();
        data.put("id", "1");
        data.put("b", canalText(NON_ASCII_BYTES));
        data.put("vb", canalText(NON_ASCII_BYTES));
        data.put("bl", canalText(NON_ASCII_BYTES));
        data.put("ascii", "abc");
        data.putNull("nul");

        List<RichCdcMultiplexRecord> records = parse(root, TypeMapping.defaultMapping());

        assertThat(records).hasSize(1);
        GenericRow row = toGenericRow(records.get(0));
        assertThat(row.getBinary(fieldIndex(records.get(0), "b"))).isEqualTo(NON_ASCII_BYTES);
        assertThat(row.getBinary(fieldIndex(records.get(0), "vb"))).isEqualTo(NON_ASCII_BYTES);
        assertThat(row.getBinary(fieldIndex(records.get(0), "bl"))).isEqualTo(NON_ASCII_BYTES);
        assertThat(row.getBinary(fieldIndex(records.get(0), "ascii")))
                .isEqualTo("abc".getBytes(StandardCharsets.US_ASCII));
        assertThat(row.isNullAt(fieldIndex(records.get(0), "nul"))).isTrue();
        CdcRecord record = records.get(0).toRichCdcRecord().toCdcRecord();
        assertThat(record.base64EncodedFields())
                .containsExactlyInAnyOrder("b", "vb", "bl", "ascii");
    }

    @Test
    public void testUpdateOldRowBinaryValuesPreserveOriginalBytes() throws Exception {
        byte[] oldBytes = {(byte) 0x80, (byte) 0xfe, 0x01, 0x42};
        ObjectNode root = canalJson("UPDATE");
        ((ObjectNode) root.get("mysqlType")).put("b", "binary(4)").put("bl", "blob");
        ObjectNode data = root.withArray("data").addObject();
        data.put("id", "1");
        data.put("b", canalText(NON_ASCII_BYTES));
        data.put("bl", canalText(NON_ASCII_BYTES));
        ObjectNode old = root.withArray("old").addObject();
        old.put("b", canalText(oldBytes));
        old.put("bl", canalText(oldBytes));

        List<RichCdcMultiplexRecord> records = parse(root, TypeMapping.defaultMapping());

        assertThat(records).hasSize(2);
        GenericRow before = toGenericRow(records.get(0));
        GenericRow after = toGenericRow(records.get(1));
        assertThat(before.getRowKind()).isEqualTo(RowKind.DELETE);
        assertThat(before.getBinary(fieldIndex(records.get(0), "b"))).isEqualTo(oldBytes);
        assertThat(before.getBinary(fieldIndex(records.get(0), "bl"))).isEqualTo(oldBytes);
        assertThat(after.getRowKind()).isEqualTo(RowKind.INSERT);
        assertThat(after.getBinary(fieldIndex(records.get(1), "b"))).isEqualTo(NON_ASCII_BYTES);
        assertThat(after.getBinary(fieldIndex(records.get(1), "bl"))).isEqualTo(NON_ASCII_BYTES);
    }

    @Test
    public void testToStringMappingKeepsBinaryAsText() throws Exception {
        ObjectNode root = canalJson("INSERT");
        ((ObjectNode) root.get("mysqlType")).put("b", "binary(4)");
        ObjectNode data = root.withArray("data").addObject();
        data.put("id", "1");
        data.put("b", canalText(NON_ASCII_BYTES));

        List<RichCdcMultiplexRecord> records =
                parse(root, TypeMapping.parse(new String[] {"to-string"}));

        CdcRecord record = records.get(0).toRichCdcRecord().toCdcRecord();
        assertThat(record.base64EncodedFields()).isEmpty();
        assertThat(record.data()).containsEntry("b", canalText(NON_ASCII_BYTES));
        assertThat(records.get(0).cdcSchema().fields().get(fieldIndex(records.get(0), "b")).type())
                .isEqualTo(DataTypes.STRING());
    }

    @Test
    public void testLongtextToBytesAndBitAreNotMarked() throws Exception {
        String text = "caf\u00e9";
        ObjectNode root = canalJson("INSERT");
        ((ObjectNode) root.get("mysqlType")).put("lt", "longtext").put("bits", "bit(16)");
        ObjectNode data = root.withArray("data").addObject();
        data.put("id", "1");
        data.put("lt", text);
        data.put("bits", "258");

        List<RichCdcMultiplexRecord> records =
                parse(root, TypeMapping.parse(new String[] {"longtext-to-bytes"}));

        CdcRecord record = records.get(0).toRichCdcRecord().toCdcRecord();
        assertThat(record.base64EncodedFields()).isEmpty();
        assertThat(record.data()).containsEntry("lt", text).containsEntry("bits", "258");
    }

    private static ObjectNode canalJson(String type) {
        ObjectNode root = MAPPER.createObjectNode();
        root.put("database", "test_db").put("table", "test_table").put("isDdl", false);
        root.put("type", type);
        root.putArray("pkNames").add("id");
        root.putObject("mysqlType").put("id", "int");
        root.putArray("data");
        return root;
    }

    /** Canal renders each byte of a binary column as the ISO-8859-1 char with that code. */
    private static String canalText(byte[] bytes) {
        return new String(bytes, StandardCharsets.ISO_8859_1);
    }

    private static List<RichCdcMultiplexRecord> parse(JsonNode root, TypeMapping typeMapping) {
        CanalRecordParser parser = new CanalRecordParser(typeMapping, Collections.emptyList());
        parser.buildSchema(new CdcSourceRecord(root));
        return parser.extractRecords();
    }

    private static GenericRow toGenericRow(RichCdcMultiplexRecord record) {
        Optional<GenericRow> row =
                CdcRecordUtils.toGenericRow(
                        record.toRichCdcRecord().toCdcRecord(), record.cdcSchema().fields(), true);
        assertThat(row).isPresent();
        return row.get();
    }

    private static int fieldIndex(RichCdcMultiplexRecord record, String name) {
        List<DataField> fields = record.cdcSchema().fields();
        for (int i = 0; i < fields.size(); i++) {
            if (fields.get(i).name().equals(name)) {
                return i;
            }
        }
        throw new IllegalArgumentException("Field not found: " + name);
    }
}
