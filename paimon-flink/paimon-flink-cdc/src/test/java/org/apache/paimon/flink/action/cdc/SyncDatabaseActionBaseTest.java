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

import org.apache.paimon.flink.action.cdc.kafka.KafkaSyncDatabaseAction;
import org.apache.paimon.flink.action.cdc.mongodb.MongoDBSyncDatabaseAction;
import org.apache.paimon.flink.action.cdc.pulsar.PulsarSyncDatabaseAction;
import org.apache.paimon.flink.sink.cdc.CdcRecord;
import org.apache.paimon.flink.sink.cdc.CdcSchema;
import org.apache.paimon.flink.sink.cdc.RichCdcMultiplexRecord;
import org.apache.paimon.flink.sink.cdc.RichCdcMultiplexRecordEventParser;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tests for {@link SyncDatabaseActionBase}. */
public class SyncDatabaseActionBaseTest {
    private static final String ANY_DB = "any_db";
    private static final String WHITE_DB = "white_db";
    private static final String BLACK_DB = "black_db";
    private static final String WHITE_TBL = "white_tbl";
    private static final String BLACK_TBL = "black_tbl";

    private SyncDatabaseActionBase kafkaSyncDbAction;
    private RichCdcMultiplexRecord whiteAnyDbCdcRecord;
    private RichCdcMultiplexRecord blackAnyDbCdcRecord;
    private RichCdcMultiplexRecord whiteCdcRecord;
    private RichCdcMultiplexRecord blackCdcRecord;
    private RichCdcMultiplexRecord whiteDbBlackTblCdcRecord;
    private RichCdcMultiplexRecord blackDbWhiteTblCdcRecord;

    @TempDir private java.nio.file.Path tmp;

    @BeforeEach
    public void setUp() throws Exception {
        LocalFileIO localFileIO = new LocalFileIO();
        Path defaultDb = new Path(tmp.toString(), "default.db");
        localFileIO.mkdirs(defaultDb);

        kafkaSyncDbAction =
                new KafkaSyncDatabaseAction(
                        "default",
                        Collections.singletonMap("warehouse", tmp.toString()),
                        new HashMap<>());

        Map<String, String> rawData = new HashMap<>();
        rawData.put("field", "value");

        CdcRecord cdcData = new CdcRecord(RowKind.INSERT, rawData);
        whiteAnyDbCdcRecord = new RichCdcMultiplexRecord(ANY_DB, WHITE_TBL, null, cdcData);
        blackAnyDbCdcRecord = new RichCdcMultiplexRecord(ANY_DB, BLACK_TBL, null, cdcData);
        whiteCdcRecord = new RichCdcMultiplexRecord(WHITE_DB, WHITE_TBL, null, cdcData);
        blackCdcRecord = new RichCdcMultiplexRecord(BLACK_DB, WHITE_TBL, null, cdcData);

        whiteDbBlackTblCdcRecord = new RichCdcMultiplexRecord(WHITE_DB, BLACK_TBL, null, cdcData);
        blackDbWhiteTblCdcRecord = new RichCdcMultiplexRecord(BLACK_DB, WHITE_TBL, null, cdcData);
    }

    @Test
    public void testSyncTablesWithoutDbLists() throws NoSuchMethodException, IOException {

        kafkaSyncDbAction.includingTables(WHITE_TBL);
        kafkaSyncDbAction.excludingTables(BLACK_TBL);

        RichCdcMultiplexRecordEventParser parser =
                (RichCdcMultiplexRecordEventParser)
                        kafkaSyncDbAction.buildEventParserFactory().create();
        List<CdcRecord> parsedRecords;

        parser.setRawEvent(whiteAnyDbCdcRecord);
        parsedRecords = parser.parseRecords();
        assertEquals(1, parsedRecords.size());

        parser.setRawEvent(blackAnyDbCdcRecord);
        parsedRecords = parser.parseRecords();
        assertEquals(0, parsedRecords.size());
    }

    @Test
    public void testSyncTablesWithDbList() {
        kafkaSyncDbAction.includingDbs(WHITE_DB);
        kafkaSyncDbAction.excludingDbs(BLACK_DB);
        RichCdcMultiplexRecordEventParser parser =
                (RichCdcMultiplexRecordEventParser)
                        kafkaSyncDbAction.buildEventParserFactory().create();
        List<CdcRecord> parsedRecords;

        parser.setRawEvent(whiteAnyDbCdcRecord);
        parsedRecords = parser.parseRecords();
        assertEquals(0, parsedRecords.size());

        parser.setRawEvent(blackAnyDbCdcRecord);
        parsedRecords = parser.parseRecords();
        assertEquals(0, parsedRecords.size());

        // white db and white table
        parser.setRawEvent(whiteCdcRecord);
        parsedRecords = parser.parseRecords();
        assertEquals(1, parsedRecords.size());

        parser.setRawEvent(blackAnyDbCdcRecord);
        parsedRecords = parser.parseRecords();
        assertEquals(0, parsedRecords.size());
    }

    @Test
    public void testSycTablesCrossDB() {
        kafkaSyncDbAction.includingDbs(WHITE_DB);
        kafkaSyncDbAction.excludingDbs(BLACK_DB);
        kafkaSyncDbAction.excludingTables(BLACK_TBL);
        RichCdcMultiplexRecordEventParser parser =
                (RichCdcMultiplexRecordEventParser)
                        kafkaSyncDbAction.buildEventParserFactory().create();
        List<CdcRecord> parsedRecords;
        parser.setRawEvent(whiteDbBlackTblCdcRecord);
        parsedRecords = parser.parseRecords();
        assertEquals(0, parsedRecords.size());
        parser.setRawEvent(blackDbWhiteTblCdcRecord);
        parsedRecords = parser.parseRecords();
        assertEquals(0, parsedRecords.size());
    }

    @Test
    public void testMetadataComputedColumnInDiscoveredAppendOnlyTable() {
        kafkaSyncDbAction.withMetadataColumnPrefix("__kafka_");
        kafkaSyncDbAction.withMetadataColumns(Collections.singletonList("timestamp"));
        kafkaSyncDbAction.withComputedColumnArgs(
                Collections.singletonList("dt=date_format(__kafka_timestamp,yyyy-MM-dd)"));
        kafkaSyncDbAction.withPartitionKeys("dt");

        RichCdcMultiplexRecordEventParser parser = newParser();
        parser.setRawEvent(metadataRecord());

        Schema schema = parser.parseNewTable().get();
        assertEquals(
                Arrays.asList("id", "dt", "__kafka_timestamp"),
                schema.fields().stream().map(DataField::name).collect(Collectors.toList()));
        assertEquals(Collections.singletonList("dt"), schema.partitionKeys());
        assertTrue(schema.primaryKeys().isEmpty());
    }

    @Test
    public void testComputedColumnOnSourceFieldAllowedForRecordDrivenSource() {
        // The fields of the synchronized tables are known only when their records arrive.
        kafkaSyncDbAction.withComputedColumnArgs(
                Collections.singletonList("dt=date_format(create_time,yyyy-MM-dd)"));

        RichCdcMultiplexRecordEventParser parser = newParser();
        parser.setRawEvent(sourceFieldRecord());

        Schema schema = parser.parseNewTable().get();
        assertEquals(
                Arrays.asList("id", "create_time", "dt"),
                schema.fields().stream().map(DataField::name).collect(Collectors.toList()));
    }

    @Test
    public void testComputedColumnOnSourceFieldRejectedForMongoDBDatabaseSync() {
        // MongoDB records don't carry a reliable table schema, so the reference must keep failing
        // while the action is built.
        MongoDBSyncDatabaseAction action =
                new MongoDBSyncDatabaseAction(
                        "default",
                        Collections.singletonMap("warehouse", tmp.toString()),
                        new HashMap<>());
        action.withComputedColumnArgs(
                Collections.singletonList("dt=date_format(create_time,yyyy-MM-dd)"));

        assertThatThrownBy(action::buildEventParserFactory)
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("Referenced field 'create_time'");
    }

    @Test
    public void testMetadataComputedColumnRejectedForDiscoveredPrimaryKeyTable() {
        kafkaSyncDbAction.withMetadataColumnPrefix("__kafka_");
        kafkaSyncDbAction.withMetadataColumns(Collections.singletonList("timestamp"));
        kafkaSyncDbAction.withComputedColumnArgs(
                Collections.singletonList("dt=date_format(__kafka_timestamp,yyyy-MM-dd)"));
        kafkaSyncDbAction.withPartitionKeys("dt");
        kafkaSyncDbAction.withPrimaryKeys("id", "dt");

        RichCdcMultiplexRecordEventParser parser = newParser();
        parser.setRawEvent(metadataRecord());

        // The metadata value of a row can change between insert and delete, so it must not
        // become part of the key or the partition of a table with primary keys.
        assertThatThrownBy(parser::parseNewTable)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Computed column 'dt'")
                .hasMessageContaining("only supported for append-only tables");
    }

    @Test
    public void testMetadataComputedColumnRejectedWhenPartitionMeetsSourcePrimaryKeys() {
        kafkaSyncDbAction.withMetadataColumnPrefix("__kafka_");
        kafkaSyncDbAction.withMetadataColumns(Collections.singletonList("timestamp"));
        kafkaSyncDbAction.withComputedColumnArgs(
                Collections.singletonList("dt=date_format(__kafka_timestamp,yyyy-MM-dd)"));
        kafkaSyncDbAction.withPartitionKeys("dt");

        RichCdcMultiplexRecordEventParser parser = newParser();
        parser.setRawEvent(metadataRecord(true));

        assertThatThrownBy(parser::parseNewTable)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Computed column 'dt'")
                .hasMessageContaining("only supported for append-only tables");
    }

    @Test
    public void testComputedColumnOnSourceColumnOverwrittenByMetadataRejected() {
        // The parser overwrites a source column named like a metadata column with the metadata
        // value, so a computed column reading it is metadata-based as well.
        kafkaSyncDbAction.withMetadataColumns(Collections.singletonList("topic"));
        kafkaSyncDbAction.withComputedColumnArgs(Collections.singletonList("s=substring(topic,0)"));

        CdcSchema cdcSchema =
                CdcSchema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("topic", DataTypes.STRING())
                        .column("s", DataTypes.STRING())
                        .primaryKey("id")
                        .build();
        Map<String, String> data = new HashMap<>();
        data.put("id", "1");
        data.put("topic", "source-value");
        RichCdcMultiplexRecordEventParser parser = newParser();
        parser.setRawEvent(new RichCdcMultiplexRecord(ANY_DB, WHITE_TBL, cdcSchema, record(data)));

        assertThatThrownBy(parser::parseNewTable)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Computed column 's'")
                .hasMessageContaining("only supported for append-only tables");
    }

    @Test
    public void testMetadataColumnRejectedForSourceWithoutMetadata() {
        // The database-sync factory forwards --metadata_column to every connector. Sources
        // without metadata converters must report a configuration error instead of an NPE.
        assertThatThrownBy(
                        () ->
                                new PulsarSyncDatabaseAction(
                                                "default",
                                                Collections.singletonMap(
                                                        "warehouse", tmp.toString()),
                                                new HashMap<>())
                                        .withMetadataColumns(Collections.singletonList("topic")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("PULSAR")
                .hasMessageContaining("does not support metadata columns");
        assertThatThrownBy(
                        () ->
                                CdcMetadataProcessor.converter(
                                        SyncJobHandler.SourceType.MONGODB, "topic"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("MONGODB")
                .hasMessageContaining("does not support metadata columns");
    }

    @Test
    public void testMetadataComputedColumnRejectedForExistingDestinationKeys() {
        kafkaSyncDbAction.withMetadataColumnPrefix("__kafka_");
        kafkaSyncDbAction.withMetadataColumns(Collections.singletonList("timestamp"));
        kafkaSyncDbAction.withComputedColumnArgs(
                Collections.singletonList("dt=date_format(__kafka_timestamp,yyyy-MM-dd)"));
        kafkaSyncDbAction.withPartitionKeys("dt");
        kafkaSyncDbAction.syncPKeysFromSourceSchema(false);

        RichCdcMultiplexRecordEventParser parser = newParser();
        parser.setRawEvent(metadataRecord());

        // The destination already exists with PRIMARY KEY(id, dt). Its real keys must be used
        // instead of the keys of the schema that would be created.
        assertThatThrownBy(() -> parser.parseNewTable(() -> Optional.of(Arrays.asList("id", "dt"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Computed column 'dt'")
                .hasMessageContaining("only supported for append-only tables");
    }

    @Test
    public void testMetadataComputedColumnAllowedForExistingAppendOnlyDestination() {
        kafkaSyncDbAction.withMetadataColumnPrefix("__kafka_");
        kafkaSyncDbAction.withMetadataColumns(Collections.singletonList("timestamp"));
        kafkaSyncDbAction.withComputedColumnArgs(
                Collections.singletonList("dt=date_format(__kafka_timestamp,yyyy-MM-dd)"));
        kafkaSyncDbAction.withPartitionKeys("dt");
        kafkaSyncDbAction.syncPKeysFromSourceSchema(false);

        RichCdcMultiplexRecordEventParser parser = newParser();
        parser.setRawEvent(metadataRecord());

        // An existing destination without primary keys must not fall back to the (empty) keys of
        // the schema that would be created, and must not be rejected.
        assertThat(parser.parseNewTable(() -> Optional.of(Collections.emptyList()))).isPresent();
    }

    private CdcRecord record(Map<String, String> data) {
        return new CdcRecord(RowKind.INSERT, data);
    }

    private RichCdcMultiplexRecordEventParser newParser() {
        return (RichCdcMultiplexRecordEventParser)
                kafkaSyncDbAction.buildEventParserFactory().create();
    }

    /** A record as the parser emits it: physical fields, then computed, then metadata. */
    private RichCdcMultiplexRecord metadataRecord(boolean withSourcePrimaryKeys) {
        CdcSchema.Builder builder =
                CdcSchema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("dt", DataTypes.STRING())
                        .column("__kafka_timestamp", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3));
        if (withSourcePrimaryKeys) {
            builder.primaryKey("id");
        }
        Map<String, String> data = new HashMap<>();
        data.put("id", "1");
        data.put("dt", "2026-12-05");
        data.put("__kafka_timestamp", "2026-12-05 10:00:00.000");
        return new RichCdcMultiplexRecord(ANY_DB, WHITE_TBL, builder.build(), record(data));
    }

    private RichCdcMultiplexRecord metadataRecord() {
        return metadataRecord(false);
    }

    private RichCdcMultiplexRecord sourceFieldRecord() {
        CdcSchema cdcSchema =
                CdcSchema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("create_time", DataTypes.STRING())
                        .column("dt", DataTypes.STRING())
                        .build();
        Map<String, String> data = new HashMap<>();
        data.put("id", "1");
        data.put("create_time", "2024-12-30 10:00:00.000");
        data.put("dt", "2024-12-30");
        return new RichCdcMultiplexRecord(ANY_DB, WHITE_TBL, cdcSchema, record(data));
    }
}
