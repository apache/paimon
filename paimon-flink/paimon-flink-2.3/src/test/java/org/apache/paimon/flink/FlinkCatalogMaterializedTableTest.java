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

package org.apache.paimon.flink;

import org.apache.paimon.catalog.CachingCatalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.CatalogLoader;
import org.apache.paimon.catalog.DelegateCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.catalog.CatalogMaterializedTable;
import org.apache.flink.table.catalog.CatalogMaterializedTable.RefreshMode;
import org.apache.flink.table.catalog.CatalogMaterializedTable.RefreshStatus;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.Interval;
import org.apache.flink.table.catalog.IntervalFreshness;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.ResolvedCatalogMaterializedTable;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.StartMode;
import org.apache.flink.table.catalog.TableChange;
import org.apache.flink.table.catalog.TableDistribution;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.paimon.CoreOptions.MATERIALIZED_TABLE_DEFINITION_QUERY;
import static org.apache.paimon.flink.FlinkMaterializedTableOptions.MATERIALIZED_TABLE_ORIGINAL_QUERY;
import static org.apache.paimon.flink.FlinkMaterializedTableOptions.MATERIALIZED_TABLE_REFRESH_STATUS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests the original and the expanded query of a materialized table in {@link FlinkCatalog} on
 * Flink 2.3, and what the catalog takes from a CREATE OR ALTER MATERIALIZED TABLE statement on a
 * table that exists.
 */
public class FlinkCatalogMaterializedTableTest {

    private static final String ORIGINAL_QUERY =
            "SELECT `id`, SUM(`amount`) AS `amount`\nFROM `T`\nGROUP BY `id`";
    private static final String EXPANDED_QUERY =
            "SELECT `T`.`id`, SUM(`T`.`amount`) AS `amount`\n"
                    + "FROM `test-catalog`.`db1`.`T` AS `T`\nGROUP BY `T`.`id`";
    // Flink 2.0 and 2.1 expanded this query without the alias of the source table
    private static final String EXPANDED_QUERY_OF_FLINK_2_1 =
            "SELECT `T`.`id`, SUM(`T`.`amount`) AS `amount`\n"
                    + "FROM `test-catalog`.`db1`.`T`\nGROUP BY `T`.`id`";
    private static final TableChange CHANGED_QUERY =
            TableChange.modifyDefinitionQuery(
                    ORIGINAL_QUERY + " HAVING SUM(`amount`) > 0",
                    EXPANDED_QUERY + " HAVING SUM(`T`.`amount`) > 0");
    private static final List<SchemaChange> QUERIES_OF_THE_TABLE =
            Arrays.asList(
                    SchemaChange.setOption(
                            MATERIALIZED_TABLE_DEFINITION_QUERY.key(), EXPANDED_QUERY),
                    SchemaChange.setOption(
                            MATERIALIZED_TABLE_ORIGINAL_QUERY.key(), ORIGINAL_QUERY));

    private static final ObjectPath TABLE_PATH = new ObjectPath("db1", "mt");
    private static final IntervalFreshness FRESHNESS = IntervalFreshness.ofSecond("30");
    private static final StartMode START_MODE =
            StartMode.of(StartMode.StartModeKind.FROM_BEGINNING);
    private static final Column ID = Column.physical("id", DataTypes.BIGINT().notNull());
    private static final Column AMOUNT =
            Column.physical("amount", DataTypes.BIGINT()).withComment("sum");
    private static final ResolvedSchema SCHEMA =
            new ResolvedSchema(
                    Arrays.asList(ID, AMOUNT),
                    Collections.emptyList(),
                    UniqueConstraint.primaryKey("pk", Collections.singletonList("id")));

    @TempDir Path warehouse;

    // the schema changes of every alterTable call that the Paimon catalog of the test gets
    private final List<List<SchemaChange>> alterCalls = new ArrayList<>();

    @Test
    void testCreateAndGetOriginalAndExpandedQuery() throws Exception {
        Catalog catalog = createCatalog();
        catalog.createTable(TABLE_PATH, materializedTable(), false);

        CatalogMaterializedTable actual = (CatalogMaterializedTable) catalog.getTable(TABLE_PATH);
        assertThat(actual.getOriginalQuery()).isEqualTo(ORIGINAL_QUERY);
        assertThat(actual.getExpandedQuery()).isEqualTo(EXPANDED_QUERY);
        // the original query is stored as a table option, but Flink does not see it as one
        assertThat(paimonTable(catalog, TABLE_PATH).options())
                .containsEntry("materialized-table.original-query", ORIGINAL_QUERY)
                .containsEntry(MATERIALIZED_TABLE_DEFINITION_QUERY.key(), EXPANDED_QUERY);
        assertThat(actual.getOptions()).doesNotContainKey(MATERIALIZED_TABLE_ORIGINAL_QUERY.key());
    }

    @Test
    void testFreshnessInWeeksIsRefused() throws Exception {
        Catalog catalog = createCatalog();
        // Flink 2.3 has weeks as a unit of the freshness, which Paimon does not store
        ResolvedCatalogMaterializedTable table =
                materializedTable(IntervalFreshness.of("1", Interval.TimeUnit.WEEK));
        assertThatThrownBy(() -> catalog.createTable(TABLE_PATH, table, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("TimeUnit.WEEK");
        assertThat(catalog.tableExists(TABLE_PATH)).isFalse();
    }

    // Flink 2.2 expanded the query as Flink 2.3 does, Flink 2.0 and 2.1 without the alias
    @ParameterizedTest
    @ValueSource(strings = {EXPANDED_QUERY, EXPANDED_QUERY_OF_FLINK_2_1})
    void testUnchangedStatementOnTableOfOlderFlink(String storedQuery) throws Exception {
        Catalog catalog = createCatalog();
        createTableOfOlderFlink(catalog, storedQuery);

        // the table has one stored query, and Flink 2.3 gets it as both queries
        CatalogMaterializedTable existing = (CatalogMaterializedTable) catalog.getTable(TABLE_PATH);
        assertThat(existing.getOriginalQuery()).isEqualTo(storedQuery);
        assertThat(existing.getExpandedQuery()).isEqualTo(storedQuery);

        // Flink 2.3 compares the queries of the statement with the ones of the table, so for this
        // table it sends a query change although the statement is the one that created the table
        catalog.alterTable(
                TABLE_PATH,
                materializedTable(),
                Arrays.asList(
                        TableChange.modifyDefinitionQuery(ORIGINAL_QUERY, EXPANDED_QUERY),
                        TableChange.reset("path"),
                        TableChange.reset("type")),
                false);

        assertThat(alterCalls).containsExactly(QUERIES_OF_THE_TABLE);
        CatalogMaterializedTable altered = (CatalogMaterializedTable) catalog.getTable(TABLE_PATH);
        assertThat(altered.getOriginalQuery()).isEqualTo(ORIGINAL_QUERY);
        assertThat(altered.getExpandedQuery()).isEqualTo(EXPANDED_QUERY);
    }

    @Test
    void testUnchangedStatementStoresNothing() throws Exception {
        Catalog catalog = createCatalog();
        catalog.createTable(TABLE_PATH, materializedTable(), false);
        alterCalls.clear();

        // What Flink 2.3 sends for the statement that created the table, because the catalog does
        // not return the table as the statement declares it: a reset for every option that the
        // statement does not declare, the connector and column comments of the statement, the
        // key constraint under the name of the statement, and its distribution.
        catalog.alterTable(
                TABLE_PATH,
                materializedTable(),
                Arrays.asList(
                        TableChange.reset("path"),
                        TableChange.reset("type"),
                        TableChange.set("k", "v"),
                        TableChange.set("connector", "paimon"),
                        TableChange.modifyColumnComment(AMOUNT, "sum"),
                        TableChange.modify(
                                UniqueConstraint.primaryKey(
                                        "other_name", Collections.singletonList("id"))),
                        TableChange.add(
                                TableDistribution.ofHash(Collections.singletonList("id"), 4))),
                false);
        assertThat(alterCalls).isEmpty();
        // Paimon does not get the column comments of a materialized table when it is created
        assertThat(paimonTable(catalog, TABLE_PATH).rowType().getField("amount").description())
                .isNull();

        // A statement can declare its key as the option primary-key and not as a constraint.
        // Flink then sends the option and drops the constraint that it sees, every time.
        alterCalls.clear();
        Map<String, String> options = new HashMap<>(materializedTable().getOptions());
        options.put("primary-key", "id");
        catalog.alterTable(
                TABLE_PATH,
                materializedTable().copy(options),
                Arrays.asList(
                        TableChange.reset("path"),
                        TableChange.set("primary-key", "id"),
                        TableChange.dropConstraint("pk")),
                false);
        assertThat(alterCalls).isEmpty();
        assertThat(paimonTable(catalog, TABLE_PATH).primaryKeys()).containsExactly("id");

        // An option that is removed from the statement stays. Flink resets it like path and type.
        catalog.alterTable(
                TABLE_PATH,
                materializedTable().copy(Collections.emptyMap()),
                Arrays.asList(
                        TableChange.reset("path"),
                        TableChange.reset("type"),
                        TableChange.reset("k")),
                false);
        assertThat(alterCalls).isEmpty();
        assertThat(paimonTable(catalog, TABLE_PATH).options()).containsEntry("k", "v");
    }

    @Test
    void testChangedQueryIsTaken() throws Exception {
        Catalog catalog = createCatalog();
        catalog.createTable(TABLE_PATH, materializedTable(), false);
        alterCalls.clear();

        catalog.alterTable(
                TABLE_PATH,
                materializedTable(),
                Arrays.asList(CHANGED_QUERY, TableChange.reset("path")),
                false);

        CatalogMaterializedTable altered = (CatalogMaterializedTable) catalog.getTable(TABLE_PATH);
        assertThat(altered.getOriginalQuery()).endsWith("HAVING SUM(`amount`) > 0");
        assertThat(altered.getExpandedQuery()).endsWith("HAVING SUM(`T`.`amount`) > 0");
        // nothing but the two queries is stored
        assertThat(alterCalls).hasSize(1);
        assertThat(alterCalls.get(0))
                .extracting(change -> ((SchemaChange.SetOption) change).key())
                .containsExactly(
                        MATERIALIZED_TABLE_DEFINITION_QUERY.key(),
                        MATERIALIZED_TABLE_ORIGINAL_QUERY.key());
    }

    // A statement that changes more than its query is refused as before, and nothing of it is
    // stored, also not its query.
    @ParameterizedTest
    @MethodSource("otherChanges")
    void testStatementWithOtherChangeIsRefused(TableChange change) throws Exception {
        Catalog catalog = createCatalog();
        catalog.createTable(TABLE_PATH, materializedTable(), false);
        alterCalls.clear();

        for (TableChange ofTheStatement : Arrays.asList(CHANGED_QUERY, TableChange.reset("path"))) {
            assertThatThrownBy(
                            () ->
                                    catalog.alterTable(
                                            TABLE_PATH,
                                            materializedTable(),
                                            Arrays.asList(ofTheStatement, change),
                                            false))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("Change is not supported: " + change.getClass());
        }
        assertThat(alterCalls).isEmpty();
    }

    private static List<TableChange> otherChanges() {
        return Arrays.asList(
                TableChange.add(Column.physical("added", DataTypes.BIGINT())),
                TableChange.set("k", "other"),
                TableChange.set("new", "1"),
                TableChange.set("connector", "other"),
                TableChange.set("primary-key", "amount"),
                TableChange.modify(
                        UniqueConstraint.primaryKey("pk", Collections.singletonList("amount"))),
                TableChange.dropConstraint("pk"),
                TableChange.dropDistribution());
    }

    @Test
    void testStatementWithoutQueryAndOptionIsHandledAsBefore() throws Exception {
        Catalog catalog = createCatalog();
        catalog.createTable(TABLE_PATH, materializedTable(), false);

        // ALTER MATERIALIZED TABLE ... ADD sends neither a query nor an option
        catalog.alterTable(
                TABLE_PATH,
                materializedTable(),
                Collections.singletonList(
                        TableChange.add(Column.physical("added", DataTypes.BIGINT()))),
                false);
        assertThat(paimonTable(catalog, TABLE_PATH).rowType().getFieldNames())
                .containsExactly("id", "amount", "added");
    }

    // If the refresh job of a changed query fails to start, Flink 2.3 calls the catalog with the
    // suspended table and without changes, and starts the old job again.
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testRollbackPutsQueriesBack(boolean tableOfOlderFlink) throws Exception {
        Catalog catalog = createCatalog();
        if (tableOfOlderFlink) {
            createTableOfOlderFlink(catalog, EXPANDED_QUERY_OF_FLINK_2_1);
        } else {
            catalog.createTable(TABLE_PATH, materializedTable(), false);
        }
        ResolvedCatalogMaterializedTable suspended = suspend(catalog);
        String originalQuery = suspended.getOriginalQuery();
        String expandedQuery = suspended.getExpandedQuery();
        catalog.alterTable(
                TABLE_PATH,
                suspended,
                Arrays.asList(CHANGED_QUERY, TableChange.reset("path")),
                false);
        alterCalls.clear();

        catalog.alterTable(TABLE_PATH, suspended, Collections.emptyList(), false);

        CatalogMaterializedTable restored = (CatalogMaterializedTable) catalog.getTable(TABLE_PATH);
        assertThat(restored.getOriginalQuery()).isEqualTo(originalQuery);
        assertThat(restored.getExpandedQuery()).isEqualTo(expandedQuery);
        assertThat(restored.getRefreshStatus()).isEqualTo(RefreshStatus.SUSPENDED);
        // the table of an older Flink version has no original query again
        assertThat(alterCalls)
                .containsExactly(
                        Arrays.asList(
                                SchemaChange.setOption(
                                        MATERIALIZED_TABLE_DEFINITION_QUERY.key(), expandedQuery),
                                tableOfOlderFlink
                                        ? SchemaChange.removeOption(
                                                MATERIALIZED_TABLE_ORIGINAL_QUERY.key())
                                        : SchemaChange.setOption(
                                                MATERIALIZED_TABLE_ORIGINAL_QUERY.key(),
                                                originalQuery)));
        assertThat(
                        paimonTable(catalog, TABLE_PATH)
                                .options()
                                .containsKey(MATERIALIZED_TABLE_ORIGINAL_QUERY.key()))
                .isEqualTo(!tableOfOlderFlink);
    }

    @Test
    void testCallWithoutChangesThatIsNoRollback() throws Exception {
        Catalog catalog = createCatalog();
        catalog.createTable(TABLE_PATH, materializedTable(), false);
        ResolvedCatalogMaterializedTable tableWithOtherQueries =
                new ResolvedCatalogMaterializedTable(
                        CatalogMaterializedTable.newBuilder()
                                .schema(Schema.newBuilder().fromResolvedSchema(SCHEMA).build())
                                .comment("a table")
                                .options(Collections.singletonMap("k", "v"))
                                .originalQuery("SELECT 1")
                                .expandedQuery("SELECT 1")
                                .freshness(FRESHNESS)
                                .logicalRefreshMode(
                                        CatalogMaterializedTable.LogicalRefreshMode.AUTOMATIC)
                                .refreshMode(RefreshMode.CONTINUOUS)
                                .refreshStatus(RefreshStatus.SUSPENDED)
                                .build(),
                        SCHEMA,
                        RefreshMode.CONTINUOUS,
                        FRESHNESS,
                        START_MODE);
        alterCalls.clear();

        // the stored table is not suspended, so Flink is not rolling back
        catalog.alterTable(TABLE_PATH, tableWithOtherQueries, Collections.emptyList(), false);
        // the stored table is suspended and has the queries of the passed table
        ResolvedCatalogMaterializedTable suspended = suspend(catalog);
        catalog.alterTable(TABLE_PATH, suspended, Collections.emptyList(), false);

        assertThat(alterCalls)
                .as("only the call that suspends the table stores something")
                .hasSize(1);
        assertThat(((CatalogMaterializedTable) catalog.getTable(TABLE_PATH)).getOriginalQuery())
                .isEqualTo(ORIGINAL_QUERY);
    }

    @Test
    void testOtherTableIsHandledAsBefore() throws Exception {
        Catalog catalog = createCatalog();
        ResolvedSchema schema = ResolvedSchema.of(ID, AMOUNT);
        ResolvedCatalogTable table =
                new ResolvedCatalogTable(
                        CatalogTable.newBuilder()
                                .schema(Schema.newBuilder().fromResolvedSchema(schema).build())
                                .options(Collections.singletonMap("k", "v"))
                                .build(),
                        schema);
        catalog.createTable(TABLE_PATH, table, false);
        alterCalls.clear();

        // a table that is no materialized table does not take a query, and a reset removes its
        // option
        assertThatThrownBy(
                        () ->
                                catalog.alterTable(
                                        TABLE_PATH,
                                        table,
                                        Collections.singletonList(CHANGED_QUERY),
                                        false))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Change is not supported: " + CHANGED_QUERY.getClass());
        catalog.alterTable(
                TABLE_PATH, table, Collections.singletonList(TableChange.reset("k")), false);
        // and a call without changes still reaches the catalog
        catalog.alterTable(TABLE_PATH, table, Collections.emptyList(), false);
        assertThat(alterCalls)
                .containsExactly(
                        Collections.singletonList(SchemaChange.removeOption("k")),
                        Collections.emptyList());
    }

    @Test
    void testMaterializedTableIsNotTakenFromCatalogCache() throws Exception {
        Catalog catalog = createCatalog();
        catalog.createTable(TABLE_PATH, materializedTable(), false);
        ObjectPath otherPath = new ObjectPath(TABLE_PATH.getDatabaseName(), "t");
        catalog.createTable(
                otherPath,
                new ResolvedCatalogTable(
                        CatalogTable.newBuilder()
                                .schema(Schema.newBuilder().fromResolvedSchema(SCHEMA).build())
                                .build(),
                        SCHEMA),
                false);
        // the catalog has both tables in its cache
        assertThat(catalog.tableExists(TABLE_PATH)).isTrue();
        assertThat(catalog.tableExists(otherPath)).isTrue();

        // another session changes both tables
        alterInOtherSession(
                TABLE_PATH,
                SchemaChange.setOption(MATERIALIZED_TABLE_REFRESH_STATUS.key(), "ACTIVATED"));
        alterInOtherSession(otherPath, SchemaChange.setOption("k", "v"));

        // Flink decides from the stored refresh status what it does with the refresh job, so the
        // catalog loads the materialized table again, already for the first call after the change.
        // It takes the other table from its cache.
        assertThat(((CatalogMaterializedTable) catalog.getTable(TABLE_PATH)).getRefreshStatus())
                .isEqualTo(RefreshStatus.ACTIVATED);
        assertThat(catalog.getTable(otherPath).getOptions()).doesNotContainKey("k");
    }

    @Test
    void testAlterDoesNotTakeMaterializedTableFromCatalogCache() throws Exception {
        Catalog catalog = createCatalog();
        catalog.createTable(TABLE_PATH, materializedTable(), false);
        // the catalog has the table in its cache
        assertThat(catalog.tableExists(TABLE_PATH)).isTrue();

        alterInOtherSession(TABLE_PATH, SchemaChange.setOption("k", "other"));
        alterCalls.clear();

        // The statement declares the option as the other session stored it. The catalog compares
        // it with the stored table and not with its cached copy, so there is nothing to change.
        catalog.alterTable(
                TABLE_PATH,
                materializedTable().copy(Collections.singletonMap("k", "other")),
                Arrays.asList(TableChange.reset("path"), TableChange.set("k", "other")),
                false);
        assertThat(alterCalls).isEmpty();
    }

    private Catalog createCatalog() throws Exception {
        Options options = new Options();
        options.setString("warehouse", warehouse.toString());
        org.apache.paimon.catalog.Catalog paimonCatalog =
                new DelegateCatalog(
                        CatalogFactory.createUnwrappedCatalog(
                                CatalogContext.create(options), getClass().getClassLoader())) {
                    @Override
                    public CatalogLoader catalogLoader() {
                        return wrapped.catalogLoader();
                    }

                    @Override
                    public void alterTable(
                            Identifier identifier, List<SchemaChange> changes, boolean ignore)
                            throws TableNotExistException, ColumnAlreadyExistException,
                                    ColumnNotExistException {
                        alterCalls.add(changes);
                        super.alterTable(identifier, changes, ignore);
                    }
                };
        Catalog catalog =
                FlinkCatalogFactory.createCatalog(
                        "test-catalog",
                        CachingCatalog.tryToCreate(paimonCatalog, options),
                        options);
        catalog.createDatabase(TABLE_PATH.getDatabaseName(), null, false);
        return catalog;
    }

    /** Changes a table through another catalog object, as another SQL Gateway session has it. */
    private void alterInOtherSession(ObjectPath tablePath, SchemaChange change) throws Exception {
        Options options = new Options();
        options.setString("warehouse", warehouse.toString());
        try (org.apache.paimon.catalog.Catalog otherCatalog =
                CatalogFactory.createCatalog(CatalogContext.create(options))) {
            otherCatalog.alterTable(FlinkCatalog.toIdentifier(tablePath), change, false);
        }
    }

    /**
     * Suspends the table as Flink 2.3 does before it sends the changes of a statement: it stops the
     * refresh job with a savepoint.
     *
     * @return the suspended table as Flink has it
     */
    private static ResolvedCatalogMaterializedTable suspend(Catalog catalog) throws Exception {
        catalog.alterTable(
                TABLE_PATH,
                materializedTable(),
                Arrays.asList(
                        TableChange.modifyRefreshStatus(RefreshStatus.SUSPENDED),
                        TableChange.modifyRefreshHandler("savepoint", "savepoint".getBytes())),
                false);
        CatalogMaterializedTable stored = (CatalogMaterializedTable) catalog.getTable(TABLE_PATH);
        return new ResolvedCatalogMaterializedTable(
                stored, SCHEMA, stored.getRefreshMode(), FRESHNESS, START_MODE);
    }

    private static ResolvedCatalogMaterializedTable materializedTable() {
        return materializedTable(FRESHNESS);
    }

    private static ResolvedCatalogMaterializedTable materializedTable(IntervalFreshness freshness) {
        CatalogMaterializedTable table =
                CatalogMaterializedTable.newBuilder()
                        .schema(Schema.newBuilder().fromResolvedSchema(SCHEMA).build())
                        .comment("a table")
                        .options(Collections.singletonMap("k", "v"))
                        .originalQuery(ORIGINAL_QUERY)
                        .expandedQuery(EXPANDED_QUERY)
                        .freshness(freshness)
                        .logicalRefreshMode(CatalogMaterializedTable.LogicalRefreshMode.AUTOMATIC)
                        .refreshMode(RefreshMode.CONTINUOUS)
                        .refreshStatus(RefreshStatus.INITIALIZING)
                        .build();
        return new ResolvedCatalogMaterializedTable(
                table, SCHEMA, RefreshMode.CONTINUOUS, freshness, START_MODE);
    }

    /**
     * Creates a table as {@link FlinkCatalog} stores it on Flink 2.2 and older: the definition
     * query is the only query.
     */
    private void createTableOfOlderFlink(Catalog catalog, String definitionQuery) throws Exception {
        catalog.createTable(TABLE_PATH, materializedTable(), false);
        ((FlinkCatalog) catalog)
                .catalog()
                .alterTable(
                        FlinkCatalog.toIdentifier(TABLE_PATH),
                        Arrays.asList(
                                SchemaChange.removeOption(MATERIALIZED_TABLE_ORIGINAL_QUERY.key()),
                                SchemaChange.setOption(
                                        MATERIALIZED_TABLE_DEFINITION_QUERY.key(),
                                        definitionQuery)),
                        false);
        alterCalls.clear();
    }

    private static FileStoreTable paimonTable(Catalog catalog, ObjectPath path) throws Exception {
        return (FileStoreTable)
                ((FlinkCatalog) catalog).catalog().getTable(FlinkCatalog.toIdentifier(path));
    }
}
