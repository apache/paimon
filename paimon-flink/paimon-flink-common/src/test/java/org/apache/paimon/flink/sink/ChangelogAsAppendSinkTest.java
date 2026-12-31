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

package org.apache.paimon.flink.sink;

import org.apache.paimon.flink.PaimonDataStreamSinkProvider;
import org.apache.paimon.flink.utils.StreamExecutionEnvironmentUtils;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FormatTable;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VarCharType;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.paimon.flink.LogicalTypeConversion.toLogicalType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Opt-in negotiation must retain before images without changing the default sink contract. */
class ChangelogAsAppendSinkTest {
    @Test
    void requestsBeforeImagesWhenEnabled() {
        assertThat(
                        sink(true, Collections.emptyMap(), false)
                                .getChangelogMode(ChangelogMode.upsert()))
                .isEqualTo(ChangelogMode.all());
    }

    @Test
    void leavesDefaultNegotiationUnchanged() {
        assertThat(
                        sink(false, Collections.emptyMap(), false)
                                .getChangelogMode(ChangelogMode.upsert()))
                .isEqualTo(ChangelogMode.upsert());
        assertThat(
                        sink(false, Collections.emptyMap(), false)
                                .getChangelogMode(ChangelogMode.insertOnly()))
                .isEqualTo(ChangelogMode.insertOnly());
    }

    @ParameterizedTest
    @CsvSource({
        "ignore-delete, true, ignore-delete=true",
        "ignore-update-before, true, ignore-update-before=true",
        "rowkind.field, kind, rowkind.field",
        "sink.key-only-deletes.enabled, true, sink.key-only-deletes.enabled=true"
    })
    void rejectsIncompatibleTableSettings(String option, String value, String rejectedSetting) {
        FlinkTableSink sink = sink(true, Collections.singletonMap(option, value), false);
        assertThatThrownBy(() -> sink.getChangelogMode(ChangelogMode.all()))
                .isInstanceOf(ValidationException.class)
                .hasMessage("sink.changelog-as-append does not support " + rejectedSetting + ".");
    }

    @Test
    void rejectsPrimaryKeyTables() {
        FlinkTableSink sink = sink(true, Collections.emptyMap(), true);
        assertThatThrownBy(() -> sink.getChangelogMode(ChangelogMode.all()))
                .isInstanceOf(ValidationException.class)
                .hasMessage("sink.changelog-as-append requires a non-keyed file-store table.");
    }

    @Test
    void rejectsMissingMetadataField() {
        FlinkTableSink sink =
                sink(
                        true,
                        Collections.singletonMap("sink.changelog-as-append.time-field", "missing"),
                        false);
        assertThatThrownBy(() -> sink.getChangelogMode(ChangelogMode.all()))
                .isInstanceOf(ValidationException.class)
                .hasMessage("Changelog metadata requires a physical BIGINT field: missing");
    }

    @Test
    void rejectsPayloadDefaults() {
        FileStoreTable table = table(true, Collections.emptyMap(), false);
        List<DataField> fields = new ArrayList<>(table.rowType().getFields());
        fields.set(0, fields.get(0).newDefaultValue("5"));
        when(table.rowType()).thenReturn(new RowType(fields));
        FlinkTableSink sink =
                new FlinkTableSink(ObjectIdentifier.of("catalog", "db", "log"), table, null);

        assertThatThrownBy(() -> sink.getChangelogMode(ChangelogMode.all()))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("default")
                .hasMessageContaining("played");
    }

    @Test
    void rejectsFormatTables() {
        FormatTable table = mock(FormatTable.class);
        when(table.options())
                .thenReturn(Collections.singletonMap("sink.changelog-as-append", "true"));
        assertThatThrownBy(
                        () ->
                                new FlinkFormatTableSink(
                                        ObjectIdentifier.of("catalog", "db", "log"), table, null))
                .isInstanceOf(ValidationException.class)
                .hasMessage("sink.changelog-as-append is not supported for format tables.");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void preservesInputParallelism(boolean parallelismConfigured) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(4);
        FileStoreTable table = table(true, Collections.emptyMap(), false);
        DataStream<RowData> input =
                StreamExecutionEnvironmentUtils.fromData(
                        env,
                        Collections.singletonList((RowData) GenericRowData.of(1, null, null)),
                        InternalTypeInfo.of(toLogicalType(table.rowType())));
        input.getTransformation().setParallelism(1, parallelismConfigured);
        FlinkSinkBuilder builder = mock(FlinkSinkBuilder.class, RETURNS_SELF);
        FlinkTableSink sink =
                new FlinkTableSink(ObjectIdentifier.of("catalog", "db", "log"), table, null) {
                    @Override
                    protected FlinkSinkBuilder createSinkBuilder() {
                        return builder;
                    }
                };

        ((PaimonDataStreamSinkProvider) sink.getSinkRuntimeProvider(null))
                .consumeDataStream(null, input);

        ArgumentCaptor<DataStream<RowData>> converted = ArgumentCaptor.forClass(DataStream.class);
        verify(builder).forRowData(converted.capture());
        assertThat(converted.getValue().getParallelism()).isOne();
        assertThat(converted.getValue().getTransformation().isParallelismConfigured())
                .isEqualTo(parallelismConfigured);
    }

    @Test
    void rejectsMetadataPartitionFields() {
        for (String field : new String[] {"kind", "emitted_ms"}) {
            FileStoreTable table = table(true, Collections.emptyMap(), false);
            when(table.partitionKeys()).thenReturn(Collections.singletonList(field));
            FlinkTableSink sink =
                    new FlinkTableSink(ObjectIdentifier.of("catalog", "db", "log"), table, null);
            assertThatThrownBy(() -> sink.getChangelogMode(ChangelogMode.all()))
                    .isInstanceOf(ValidationException.class)
                    .hasMessageContaining("cannot be partition fields");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"LOWER(kind)", "CAST(emitted_ms AS STRING)"})
    void rejectsStaticMetadataDerivedPartitionDuringNegotiation(String expression) {
        FileStoreTable table = table(true, Collections.emptyMap(), false);
        List<DataField> fields = new ArrayList<>(table.rowType().getFields());
        fields.add(
                new DataField(3, "partition_value", new VarCharType(VarCharType.MAX_LENGTH))
                        .newGenerationExpression(expression));
        when(table.rowType()).thenReturn(new RowType(fields));
        when(table.partitionKeys()).thenReturn(Collections.singletonList("partition_value"));
        FlinkTableSink sink =
                new FlinkTableSink(ObjectIdentifier.of("catalog", "db", "log"), table, null);

        sink.applyStaticPartition(Collections.singletonMap("partition_value", "fixed"));
        assertThatThrownBy(() -> sink.getChangelogMode(ChangelogMode.all()))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "sink.changelog-as-append cannot assign a static partition to 'partition_value' "
                                + "because it depends on changelog metadata.");
    }

    @Test
    void validatesOverwriteAtRuntimeProviderCreation() {
        FlinkTableSink sink = sink(true, Collections.emptyMap(), false);
        sink.getChangelogMode(ChangelogMode.all());
        sink.applyOverwrite(true);
        // Validation must run again if an ability is applied after changelog negotiation.
        assertThatThrownBy(() -> sink.getSinkRuntimeProvider(null))
                .isInstanceOf(ValidationException.class)
                .hasMessage("sink.changelog-as-append does not support INSERT OVERWRITE.");
        assertThatThrownBy(() -> sink.getChangelogMode(ChangelogMode.all()))
                .isInstanceOf(ValidationException.class)
                .hasMessage("sink.changelog-as-append does not support INSERT OVERWRITE.");
    }

    @Test
    void rejectsRowLevelDeletes() {
        FlinkTableSink sink = sink(true, Collections.emptyMap(), false);
        // Delete push-down and Data Evolution deletes do not reach changelog negotiation.
        assertThatThrownBy(() -> sink.applyDeleteFilters(Collections.emptyList()))
                .isInstanceOf(ValidationException.class)
                .hasMessage("sink.changelog-as-append does not support row-level DELETE.");
        assertThatThrownBy(() -> sink.applyRowLevelDelete(null))
                .isInstanceOf(ValidationException.class)
                .hasMessage("sink.changelog-as-append does not support row-level DELETE.");
    }

    private FlinkTableSink sink(boolean enabled, Map<String, String> extra, boolean keyed) {
        return new FlinkTableSink(
                ObjectIdentifier.of("catalog", "db", "log"), table(enabled, extra, keyed), null);
    }

    private FileStoreTable table(boolean enabled, Map<String, String> extra, boolean keyed) {
        FileStoreTable table = mock(FileStoreTable.class);
        Map<String, String> options = new HashMap<>();
        options.put("sink.changelog-as-append", Boolean.toString(enabled));
        options.put("sink.changelog-as-append.kind-field", "kind");
        options.put("sink.changelog-as-append.time-field", "emitted_ms");
        options.putAll(extra);
        when(table.options()).thenReturn(options);
        when(table.primaryKeys())
                .thenReturn(keyed ? Collections.singletonList("played") : Collections.emptyList());
        when(table.partitionKeys()).thenReturn(Collections.emptyList());
        when(table.rowType())
                .thenReturn(
                        RowType.of(
                                new DataType[] {
                                    new IntType(),
                                    new VarCharType(VarCharType.MAX_LENGTH),
                                    new BigIntType()
                                },
                                new String[] {"played", "kind", "emitted_ms"}));
        return table;
    }
}
