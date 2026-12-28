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
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.LowerTransform;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.BranchManager;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.paimon.catalog.Identifier.SYSTEM_BRANCH_PREFIX;
import static org.apache.paimon.catalog.Identifier.SYSTEM_TABLE_SPLITTER;
import static org.assertj.core.api.Assertions.assertThat;

/** Unit tests for {@link OptionsTableTest}. */
public class OptionsTableTest extends TableTestBase {

    private static final String tableName = "MyTable";
    private OptionsTable optionsTable;
    private SchemaManager schemaManager;

    @BeforeEach
    public void before() throws Exception {
        Identifier identifier = identifier(tableName);
        Schema schema =
                Schema.newBuilder()
                        .column("product_id", DataTypes.INT())
                        .column("price", DataTypes.INT())
                        .column("sales", DataTypes.INT())
                        .primaryKey("product_id")
                        .option(CoreOptions.MERGE_ENGINE.key(), "deduplicate")
                        .option(CoreOptions.TAG_AUTOMATIC_CREATION.key(), "watermark")
                        .option(CoreOptions.TAG_CREATION_PERIOD.key(), "daily")
                        .build();
        catalog.createTable(identifier, schema, true);
        optionsTable = (OptionsTable) catalog.getTable(identifier(tableName + "$options"));

        FileIO fileIO = LocalFileIO.create();
        Path tablePath = new Path(String.format("%s/%s.db/%s", warehouse, database, tableName));
        schemaManager = new FileSystemSchemaManager(fileIO, tablePath);
    }

    @Test
    public void testOptionsTable() throws Exception {
        List<InternalRow> expectRow = getExpectedResult();
        List<InternalRow> result = read(optionsTable);
        assertThat(result).containsExactlyElementsOf(expectRow);
    }

    @Test
    public void testBranchOptionsTable() throws Exception {
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier(tableName));
        table.createBranch("b1");
        // verify that branch file exist
        BranchManager branchManager = table.branchManager();
        assertThat(branchManager.branchExists("b1")).isTrue();
        SchemaManager schemaManagerBranch = schemaManager.copyWithBranch("b1");
        Map<String, String> newOptions = new HashMap<>();
        newOptions.put(CoreOptions.IGNORE_DELETE.key(), "true");
        SchemaUtils.forceCommit(
                schemaManagerBranch,
                Schema.newBuilder()
                        .column("product_id", DataTypes.INT())
                        .column("price", DataTypes.INT())
                        .column("sales", DataTypes.INT())
                        .primaryKey("product_id")
                        .option(CoreOptions.MERGE_ENGINE.key(), "deduplicate")
                        .option(CoreOptions.TAG_AUTOMATIC_CREATION.key(), "watermark")
                        .option(CoreOptions.TAG_CREATION_PERIOD.key(), "daily")
                        .option(CoreOptions.CONSUMER_ID.key(), "id0")
                        .build());
        OptionsTable branchOptionsTable =
                (OptionsTable)
                        catalog.getTable(
                                identifier(
                                        tableName
                                                + SYSTEM_TABLE_SPLITTER
                                                + SYSTEM_BRANCH_PREFIX
                                                + "b1"
                                                + "$options"));
        List<InternalRow> expectRow = getExpectedResult(schemaManagerBranch);
        List<InternalRow> result = read(branchOptionsTable);
        assertThat(result).containsExactlyElementsOf(expectRow);
    }

    @Test
    public void testExecuteFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(OptionsTable.TABLE_TYPE);
        int key = builder.indexOf("key");
        BinaryString mergeEngine = BinaryString.fromString(CoreOptions.MERGE_ENGINE.key());
        Predicate missing = builder.contains(key, BinaryString.fromString("ZZZ_MISSING"));

        assertThat(readWithFilter(builder.equal(key, mergeEngine), true))
                .containsExactly(
                        GenericRow.of(mergeEngine, BinaryString.fromString("deduplicate")));
        assertThat(readWithFilter(missing, true)).isEmpty();
        assertThat(readWithFilter(null, true)).containsExactlyElementsOf(getExpectedResult());
    }

    @Test
    public void testExecuteFilterBeforeProjection() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(OptionsTable.TABLE_TYPE);
        int key = builder.indexOf("key");
        int value = builder.indexOf("value");
        BinaryString mergeEngine = BinaryString.fromString(CoreOptions.MERGE_ENGINE.key());
        Predicate filter = builder.equal(key, mergeEngine);
        Predicate missing = builder.contains(key, BinaryString.fromString("ZZZ_MISSING"));

        assertThat(readWithFilter(filter, true, value))
                .containsExactly(GenericRow.of(BinaryString.fromString("deduplicate")));
        assertThat(readWithFilter(missing, true, value)).isEmpty();
    }

    @Test
    public void testReadWithoutExecuteFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(OptionsTable.TABLE_TYPE);
        int key = builder.indexOf("key");
        Predicate filter = builder.contains(key, BinaryString.fromString("ZZZ_MISSING"));
        FieldRef keyRef = new FieldRef(key, "key", OptionsTable.TABLE_TYPE.getTypeAt(key));
        LowerTransform lowerKey = new LowerTransform(Collections.singletonList(keyRef));
        BinaryString mergeEngine = BinaryString.fromString(CoreOptions.MERGE_ENGINE.key());
        Predicate transformed = builder.equal(lowerKey, mergeEngine);

        assertThat(readWithFilter(filter, false)).containsExactlyElementsOf(getExpectedResult());
        assertThat(readWithFilter(transformed, false, builder.indexOf("value")))
                .containsExactly(GenericRow.of(BinaryString.fromString("deduplicate")));
        assertThat(readWithFilter(PredicateBuilder.and(transformed, filter), false)).isEmpty();
    }

    private List<InternalRow> getExpectedResult() {
        return getExpectedResult(schemaManager);
    }

    private List<InternalRow> getExpectedResult(SchemaManager schemaManager) {
        Map<String, String> options =
                schemaManager
                        .latest()
                        .orElseThrow(() -> new RuntimeException("Table does not exist."))
                        .options();

        List<InternalRow> expectedRows = new ArrayList<>();
        for (Map.Entry<String, String> entry : options.entrySet()) {
            GenericRow genericRow =
                    GenericRow.of(
                            BinaryString.fromString(entry.getKey()),
                            BinaryString.fromString(entry.getValue()));
            expectedRows.add(genericRow);
        }
        return expectedRows;
    }

    private List<InternalRow> readWithFilter(
            Predicate predicate, boolean executeFilter, int... projection) throws Exception {
        ReadBuilder readBuilder = optionsTable.newReadBuilder().withFilter(predicate);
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
