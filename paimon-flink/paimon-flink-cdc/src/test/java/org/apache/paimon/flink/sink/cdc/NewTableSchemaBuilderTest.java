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

package org.apache.paimon.flink.sink.cdc;

import org.apache.paimon.flink.action.cdc.CdcMetadataConverter;
import org.apache.paimon.flink.action.cdc.ComputedColumn;
import org.apache.paimon.flink.action.cdc.kafka.KafkaMetadataConverter;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.apache.paimon.flink.action.cdc.ComputedColumnUtils.buildComputedColumns;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link NewTableSchemaBuilder}. */
class NewTableSchemaBuilderTest {

    private static final boolean CASE_SENSITIVE = true;

    @Test
    void testRawDdlSchemaRejectsMetadataColumnCollision() {
        CdcMetadataConverter topic = new KafkaMetadataConverter.TopicConverter();
        CdcSchema rawSchema =
                CdcSchema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("topic", DataTypes.STRING())
                        .primaryKey("k")
                        .build();

        NewTableSchemaBuilder builder =
                builder(
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new CdcMetadataConverter[] {topic},
                        false);

        // MySQL history records carry the raw DDL schema: a physical column named like a
        // metadata column must be rejected instead of silently overwritten at runtime.
        assertThatThrownBy(() -> builder.build(record(rawSchema)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("duplicate columns")
                .hasMessageContaining("topic");
    }

    @Test
    void testRawDdlSchemaAppendsComputedColumnsAndPartitionKeys() {
        CdcMetadataConverter timestamp = new KafkaMetadataConverter.TimestampConverter();
        List<ComputedColumn> computedColumns =
                buildComputedColumns(
                        Collections.singletonList("dt=date_format(timestamp,yyyy-MM-dd)"),
                        Collections.emptyList(),
                        new CdcMetadataConverter[] {timestamp},
                        CASE_SENSITIVE);
        NewTableSchemaBuilder builder =
                builder(
                        computedColumns,
                        Collections.singletonList("dt"),
                        new CdcMetadataConverter[] {timestamp},
                        false);

        CdcSchema rawSchema =
                CdcSchema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("v1", DataTypes.STRING())
                        .build();

        Schema schema = builder.build(record(rawSchema)).get();

        // DML records of MySQL carry no schema, so the computed column and the metadata column
        // must be part of the created table.
        assertThat(fieldNames(schema)).containsExactly("k", "v1", "dt", "timestamp");
        assertThat(schema.partitionKeys()).containsExactly("dt");
    }

    @Test
    void testEnrichedRecordSchemaContainsColumnsOnce() {
        CdcMetadataConverter timestamp = new KafkaMetadataConverter.TimestampConverter();
        List<ComputedColumn> computedColumns =
                buildComputedColumns(
                        Collections.singletonList("dt=date_format(timestamp,yyyy-MM-dd)"),
                        Collections.emptyList(),
                        new CdcMetadataConverter[] {timestamp},
                        CASE_SENSITIVE);
        NewTableSchemaBuilder builder =
                builder(
                        computedColumns,
                        Collections.singletonList("dt"),
                        new CdcMetadataConverter[] {timestamp},
                        true);

        CdcSchema enrichedSchema =
                CdcSchema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("dt", DataTypes.STRING())
                        .column("timestamp", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3))
                        .build();

        Schema schema = builder.build(record(enrichedSchema)).get();

        // Record parsers of Kafka-like sources already append computed and metadata columns.
        assertThat(fieldNames(schema)).containsExactly("id", "dt", "timestamp");
        assertThat(schema.partitionKeys()).containsExactly("dt");
    }

    @Test
    void testExistingDestinationKeysRejectMetadataComputedColumn() {
        CdcMetadataConverter timestamp = new KafkaMetadataConverter.TimestampConverter();
        List<ComputedColumn> computedColumns =
                buildComputedColumns(
                        Collections.singletonList("dt=date_format(timestamp,yyyy-MM-dd)"),
                        Collections.emptyList(),
                        new CdcMetadataConverter[] {timestamp},
                        CASE_SENSITIVE);
        NewTableSchemaBuilder builder =
                builder(
                        computedColumns,
                        Collections.singletonList("dt"),
                        new CdcMetadataConverter[] {timestamp},
                        true);

        CdcSchema enrichedSchema =
                CdcSchema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("dt", DataTypes.STRING())
                        .column("timestamp", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3))
                        .build();

        // An append-only destination is allowed.
        assertThat(builder.build(record(enrichedSchema))).isPresent();

        // An existing destination keeps its own primary keys, even if the schema built from the
        // source has none. Metadata-derived computed columns must not become keys.
        assertThatThrownBy(
                        () ->
                                builder.build(
                                        record(enrichedSchema),
                                        Optional.of(Arrays.asList("id", "dt"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Computed column 'dt'")
                .hasMessageContaining("only supported for append-only tables");
    }

    @Test
    void testExistingAppendOnlyDestinationAllowsMetadataComputedColumn() {
        CdcMetadataConverter timestamp = new KafkaMetadataConverter.TimestampConverter();
        List<ComputedColumn> computedColumns =
                buildComputedColumns(
                        Collections.singletonList("dt=date_format(timestamp,yyyy-MM-dd)"),
                        Collections.emptyList(),
                        new CdcMetadataConverter[] {timestamp},
                        CASE_SENSITIVE);
        NewTableSchemaBuilder builder =
                builder(
                        computedColumns,
                        Collections.singletonList("dt"),
                        new CdcMetadataConverter[] {timestamp},
                        true);

        // The source infers a primary key, but the existing destination is append-only.
        CdcSchema enrichedSchema =
                CdcSchema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("dt", DataTypes.STRING())
                        .column("timestamp", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3))
                        .primaryKey("id")
                        .build();

        // A table created from this schema would have primary keys, so the metadata reference is
        // rejected.
        assertThatThrownBy(() -> builder.build(record(enrichedSchema)))
                .isInstanceOf(IllegalArgumentException.class);

        // The existing destination has no primary keys, so the same column is allowed.
        assertThat(builder.build(record(enrichedSchema), Optional.of(Collections.emptyList())))
                .isPresent();
    }

    private NewTableSchemaBuilder builder(
            List<ComputedColumn> computedColumns,
            List<String> partitionKeys,
            CdcMetadataConverter[] metadataConverters,
            boolean recordSchemaIsEnriched) {
        return new NewTableSchemaBuilder(
                Collections.emptyMap(),
                Collections.emptyMap(),
                CASE_SENSITIVE,
                partitionKeys,
                Collections.emptyList(),
                computedColumns,
                false,
                true,
                Collections.emptyMap(),
                metadataConverters,
                recordSchemaIsEnriched);
    }

    private RichCdcMultiplexRecord record(CdcSchema schema) {
        return new RichCdcMultiplexRecord("db", "t1", schema, CdcRecord.emptyRecord());
    }

    private List<String> fieldNames(Schema schema) {
        return schema.fields().stream().map(DataField::name).collect(Collectors.toList());
    }
}
