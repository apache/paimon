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

package org.apache.paimon.flink.action.cdc.format.json;

import org.apache.paimon.data.GenericRow;
import org.apache.paimon.flink.action.cdc.CdcSourceRecord;
import org.apache.paimon.flink.action.cdc.TypeMapping;
import org.apache.paimon.flink.action.cdc.serialization.CdcJsonDeserializationSchema;
import org.apache.paimon.flink.sink.cdc.CdcRecord;
import org.apache.paimon.flink.sink.cdc.CdcRecordUtils;
import org.apache.paimon.flink.sink.cdc.RichCdcMultiplexRecord;
import org.apache.paimon.types.DataField;

import org.apache.flink.api.common.functions.util.ListCollector;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link JsonRecordParser}. */
class JsonRecordParserTest {

    @Test
    void testPreserveExplicitNullFields() throws Exception {
        String json = "{\"id\":1,\"note\":null,\"label\":\"null\",\"details\":{\"count\":2}}";
        CdcSourceRecord input =
                new CdcJsonDeserializationSchema()
                        .deserialize(json.getBytes(StandardCharsets.UTF_8));
        JsonRecordParser parser =
                new JsonRecordParser(TypeMapping.defaultMapping(), Collections.emptyList());
        List<RichCdcMultiplexRecord> records = new ArrayList<>();
        parser.flatMap(input, new ListCollector<>(records));

        assertThat(records).hasSize(1);
        RichCdcMultiplexRecord record = records.get(0);
        List<DataField> fields = record.cdcSchema().fields();
        assertThat(fields)
                .extracting(DataField::name)
                .containsExactly("id", "note", "label", "details");
        CdcRecord cdcRecord = record.toRichCdcRecord().toCdcRecord();
        assertThat(cdcRecord.data()).containsKey("note");
        GenericRow row = CdcRecordUtils.toGenericRow(cdcRecord, fields, false).get();
        assertThat(row.getString(0).toString()).isEqualTo("1");
        assertThat(row.isNullAt(1)).isTrue();
        assertThat(row.getString(2).toString()).isEqualTo("null");
        assertThat(row.getString(3).toString()).isEqualTo("{\"count\":2}");
    }
}
