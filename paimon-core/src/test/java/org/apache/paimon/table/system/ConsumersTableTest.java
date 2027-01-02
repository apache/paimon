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

package org.apache.paimon.table.system;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.consumer.Consumer;
import org.apache.paimon.consumer.ConsumerManager;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.UpperTransform;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Unit tests for {@link ConsumersTable}. */
public class ConsumersTableTest extends TableTestBase {

    private static final String tableName = "MyTable";

    private ConsumerManager manager;
    private ConsumersTable consumersTable;

    @BeforeEach
    public void before() throws Exception {
        Identifier identifier = identifier(tableName);
        Schema schema =
                Schema.newBuilder()
                        .column("product_id", DataTypes.INT())
                        .column("price", DataTypes.INT())
                        .column("sales", DataTypes.INT())
                        .primaryKey("product_id")
                        .option(CoreOptions.CHANGELOG_PRODUCER.key(), "input")
                        .option(CoreOptions.BUCKET.key(), "2")
                        .build();
        catalog.createTable(identifier, schema, true);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        manager = new ConsumerManager(table.fileIO(), table.location());
        manager.resetConsumer("id1", new Consumer(5));
        manager.resetConsumer("id2", new Consumer(6));
        consumersTable = (ConsumersTable) catalog.getTable(identifier(tableName + "$consumers"));
    }

    @Test
    public void testPartitionRecordCount() throws Exception {
        List<InternalRow> expectRow = getExpectedResult();
        List<InternalRow> result = read(consumersTable);
        assertThat(result).containsExactlyInAnyOrderElementsOf(expectRow);
    }

    @Test
    public void testFilterByConsumerIdEqual() throws Exception {
        Predicate predicate = consumerIdEqual("id1");
        List<InternalRow> expectedRow =
                Arrays.asList(GenericRow.of(BinaryString.fromString("id1"), 5L));
        List<InternalRow> result = readWithFilter(consumersTable, predicate);
        assertThat(result).containsExactlyElementsOf(expectedRow);
    }

    @Test
    public void testFilterByConsumerIdEqualNoMatch() throws Exception {
        Predicate predicate = consumerIdEqual("id999");
        List<InternalRow> result = readWithFilter(consumersTable, predicate);
        assertThat(result).isEmpty();
    }

    @Test
    public void testConsumerIdWithTrailingSlash() throws Exception {
        Predicate alias = consumerIdEqual("id1/");

        assertThat(readWithFilter(consumersTable, alias, true)).isEmpty();
        assertThat(readWithFilter(consumersTable, alias)).isEmpty();
    }

    @Test
    public void testFilterByConsumerIdWithEmbeddedSlash() throws Exception {
        manager.resetConsumer("team/alice", new Consumer(8));

        assertThat(readWithFilter(consumersTable, consumerIdEqual("team/alice"), true))
                .containsExactly(GenericRow.of(BinaryString.fromString("team/alice"), 8L));
    }

    @Test
    public void testConsumerIdInWithPathAlias() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(consumersTable.rowType());
        BinaryString id = BinaryString.fromString("id2");
        Predicate predicate = builder.in(0, Arrays.asList(BinaryString.fromString("id1//"), id));

        assertThat(readWithFilter(consumersTable, predicate))
                .containsExactly(GenericRow.of(id, 6L));
    }

    @Test
    public void testConsumerIdWithPathAliasBeforeProjection() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(consumersTable.rowType());
        Predicate filter =
                PredicateBuilder.and(
                        consumerIdEqual("id1/"),
                        builder.in(0, Arrays.asList(BinaryString.fromString("id1/"), null)));

        int nextSnapshotId = builder.indexOf("next_snapshot_id");
        assertThat(readWithFilter(consumersTable, filter, true, nextSnapshotId)).isEmpty();
    }

    @Test
    public void testFilterByConsumerIdTransform() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(ConsumersTable.TABLE_TYPE);
        DataField consumerIdField = ConsumersTable.TABLE_TYPE.getFields().get(0);
        UpperTransform upperConsumerId =
                new UpperTransform(
                        Collections.singletonList(
                                new FieldRef(0, consumerIdField.name(), consumerIdField.type())));
        Predicate predicate = builder.equal(upperConsumerId, BinaryString.fromString("ID1"));
        List<InternalRow> expectedRow =
                Arrays.asList(GenericRow.of(BinaryString.fromString("id1"), 5L));
        List<InternalRow> result = readWithFilter(consumersTable, predicate);
        assertThat(result).containsExactlyElementsOf(expectedRow);
    }

    @Test
    public void testFilterByConsumerIdIn() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(ConsumersTable.TABLE_TYPE);
        Predicate predicate = builder.in(0, Arrays.asList("id1", "id999"));
        List<InternalRow> expectedRow =
                Arrays.asList(GenericRow.of(BinaryString.fromString("id1"), 5L));
        List<InternalRow> result = readWithFilter(consumersTable, predicate);
        assertThat(result).containsExactlyElementsOf(expectedRow);
    }

    @Test
    public void testFilterByConsumerIdInNoMatch() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(ConsumersTable.TABLE_TYPE);
        Predicate predicate = builder.in(0, Arrays.asList("id998", "id999"));
        List<InternalRow> result = readWithFilter(consumersTable, predicate);
        assertThat(result).isEmpty();
    }

    @Test
    public void testExecuteFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(ConsumersTable.TABLE_TYPE);
        Predicate filter =
                builder.contains(builder.indexOf("consumer_id"), BinaryString.fromString("ZZZ"));

        assertThat(readWithFilter(consumersTable, filter, true)).isEmpty();
        assertThat(readWithFilter(consumersTable, null, true))
                .containsExactlyInAnyOrderElementsOf(getExpectedResult());
    }

    @Test
    public void testExecuteFilterWithConsumerId() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(ConsumersTable.TABLE_TYPE);
        Predicate filter =
                PredicateBuilder.and(
                        consumerIdEqual("id1"),
                        builder.equal(builder.indexOf("next_snapshot_id"), 6L));

        assertThat(readWithFilter(consumersTable, filter, true)).isEmpty();
    }

    @Test
    public void testExecuteFilterBeforeProjection() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(ConsumersTable.TABLE_TYPE);
        Predicate filter =
                builder.contains(builder.indexOf("consumer_id"), BinaryString.fromString("2"));
        int nextSnapshotId = builder.indexOf("next_snapshot_id");

        assertThat(readWithFilter(consumersTable, filter, true, nextSnapshotId))
                .containsExactly(GenericRow.of(6L));
    }

    private List<InternalRow> getExpectedResult() throws IOException {
        Map<String, Long> consumers = manager.consumers();
        return consumers.entrySet().stream()
                .map(
                        entry ->
                                GenericRow.of(
                                        BinaryString.fromString(entry.getKey()), entry.getValue()))
                .collect(Collectors.toList());
    }

    private Predicate consumerIdEqual(String consumerId) {
        PredicateBuilder builder = new PredicateBuilder(ConsumersTable.TABLE_TYPE);
        return builder.equal(0, BinaryString.fromString(consumerId));
    }

    private List<InternalRow> readWithFilter(Table table, Predicate predicate) throws Exception {
        return readWithFilter(table, predicate, false);
    }

    private List<InternalRow> readWithFilter(
            Table table, Predicate predicate, boolean executeFilter, int... projection)
            throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(predicate);
        if (projection.length > 0) {
            readBuilder.withProjection(projection);
        }
        TableRead read = readBuilder.newRead();
        if (executeFilter) {
            read = read.executeFilter();
        }
        RecordReader<InternalRow> reader = read.createReader(readBuilder.newScan().plan());
        InternalRowSerializer serializer = new InternalRowSerializer(readBuilder.readType());
        List<InternalRow> rows = new ArrayList<>();
        reader.forEachRemaining(row -> rows.add(serializer.copy(row)));
        return rows;
    }
}
