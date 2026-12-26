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

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.flink.utils.MaterializedTableUtils;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.SchemaChange;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.client.program.rest.RestClusterClient;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.testutils.CommonTestUtils;
import org.apache.flink.runtime.client.JobStatusMessage;
import org.apache.flink.runtime.jobgraph.JobType;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.JobMessageParameters;
import org.apache.flink.runtime.rest.messages.MessageHeaders;
import org.apache.flink.runtime.rest.messages.RequestBody;
import org.apache.flink.runtime.rest.messages.ResponseBody;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointConfigHeaders;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointConfigInfo;
import org.apache.flink.runtime.rest.messages.job.JobDetailsInfo;
import org.apache.flink.runtime.rest.util.RestMapperUtils;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.CatalogBaseTable;
import org.apache.flink.table.catalog.CatalogMaterializedTable;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedCatalogBaseTable;
import org.apache.flink.table.catalog.ResolvedCatalogMaterializedTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.gateway.api.endpoint.EndpointVersion;
import org.apache.flink.table.gateway.api.operation.OperationHandle;
import org.apache.flink.table.gateway.api.results.TableInfo;
import org.apache.flink.table.gateway.api.session.SessionEnvironment;
import org.apache.flink.table.gateway.api.session.SessionHandle;
import org.apache.flink.table.gateway.api.utils.SqlGatewayException;
import org.apache.flink.table.gateway.rest.util.SqlGatewayRestEndpointExtension;
import org.apache.flink.table.gateway.service.SqlGatewayServiceImpl;
import org.apache.flink.table.gateway.service.utils.IgnoreExceptionHandler;
import org.apache.flink.table.gateway.service.utils.SqlGatewayServiceExtension;
import org.apache.flink.table.gateway.workflow.scheduler.EmbeddedQuartzScheduler;
import org.apache.flink.table.planner.factories.TestValuesTableFactory;
import org.apache.flink.table.refresh.ContinuousRefreshHandler;
import org.apache.flink.table.refresh.ContinuousRefreshHandlerSerializer;
import org.apache.flink.table.shaded.org.quartz.JobKey;
import org.apache.flink.test.junit5.InjectClusterClient;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.testutils.executor.TestExecutorExtension;
import org.apache.flink.types.Row;
import org.apache.flink.util.concurrent.ExecutorThreadFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static org.apache.flink.table.catalog.CommonCatalogOptions.TABLE_CATALOG_STORE_KIND;
import static org.apache.flink.table.factories.FactoryUtil.WORKFLOW_SCHEDULER_TYPE;
import static org.apache.flink.table.gateway.service.utils.SqlGatewayServiceTestUtil.awaitOperationTermination;
import static org.apache.flink.table.gateway.service.utils.SqlGatewayServiceTestUtil.fetchAllResults;
import static org.apache.flink.test.util.TestUtils.waitUntilAllTasksAreRunning;
import static org.apache.paimon.CoreOptions.MATERIALIZED_TABLE_DEFINITION_QUERY;
import static org.apache.paimon.flink.FlinkMaterializedTableOptions.MATERIALIZED_TABLE_ORIGINAL_QUERY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test the support of Materialized Table. */
public class MaterializedTableITCase {
    private static final String FILE_CATALOG_STORE = "file_store";
    private static final String TEST_CATALOG_PREFIX = "test_catalog";
    protected static final String TEST_DEFAULT_DATABASE = "default";

    private static final AtomicLong COUNTER = new AtomicLong(0);

    private static final Identifier USER_AMOUNTS =
            Identifier.create(TEST_DEFAULT_DATABASE, "user_amounts");
    private static final String USER_AMOUNTS_QUERY =
            "SELECT user_id, SUM(payment_amount_cents) AS amount"
                    + " FROM datagenSource GROUP BY user_id";
    // the same query with a user_id that cannot be null
    private static final String USER_AMOUNTS_NOT_NULL_QUERY =
            "SELECT COALESCE(user_id, 0) AS user_id, SUM(payment_amount_cents) AS amount"
                    + " FROM datagenSource GROUP BY COALESCE(user_id, 0)";
    // the same query with one more column at the end
    private static final String USER_AMOUNTS_AND_COUNTS_QUERY =
            "SELECT user_id, SUM(payment_amount_cents) AS amount, COUNT(*) AS order_count"
                    + " FROM datagenSource GROUP BY user_id";

    @RegisterExtension
    @Order(1)
    static final MiniClusterExtension MINI_CLUSTER =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(2)
                            .build());

    @RegisterExtension
    @Order(2)
    protected static final SqlGatewayServiceExtension SQL_GATEWAY_SERVICE_EXTENSION =
            new SqlGatewayServiceExtension(MINI_CLUSTER::getClientConfiguration);

    @RegisterExtension
    @Order(3)
    protected static final TestExecutorExtension<ExecutorService> EXECUTOR_EXTENSION =
            new TestExecutorExtension<>(
                    () ->
                            Executors.newCachedThreadPool(
                                    new ExecutorThreadFactory(
                                            "SqlGatewayService Test Pool",
                                            IgnoreExceptionHandler.INSTANCE)));

    @RegisterExtension
    @Order(4)
    protected static final SqlGatewayRestEndpointExtension SQL_GATEWAY_REST_ENDPOINT_EXTENSION =
            new SqlGatewayRestEndpointExtension(SQL_GATEWAY_SERVICE_EXTENSION::getService);

    protected static SqlGatewayServiceImpl service;
    private static SessionEnvironment defaultSessionEnvironment;
    private static Path baseCatalogPath;

    private String paimonWarehousePath;
    protected String paimonCatalogName;

    protected SessionHandle sessionHandle;

    protected RestClusterClient<?> restClusterClient;

    @BeforeAll
    static void setUp(@TempDir Path temporaryFolder) throws Exception {
        service = (SqlGatewayServiceImpl) SQL_GATEWAY_SERVICE_EXTENSION.getService();

        // initialize file catalog store path
        Path fileCatalogStore = temporaryFolder.resolve(FILE_CATALOG_STORE);
        Files.createDirectory(fileCatalogStore);
        Map<String, String> catalogStoreOptions = new HashMap<>();
        catalogStoreOptions.put(TABLE_CATALOG_STORE_KIND.key(), "file");
        catalogStoreOptions.put("table.catalog-store.file.path", fileCatalogStore.toString());

        // initialize catalog base path
        baseCatalogPath = temporaryFolder.resolve(TEST_CATALOG_PREFIX);
        Files.createDirectory(baseCatalogPath);

        // workflow scheduler config
        Map<String, String> workflowSchedulerConfig = new HashMap<>();
        workflowSchedulerConfig.put(WORKFLOW_SCHEDULER_TYPE.key(), "embedded");
        workflowSchedulerConfig.put(
                "sql-gateway.endpoint.rest.address",
                SQL_GATEWAY_REST_ENDPOINT_EXTENSION.getTargetAddress());
        workflowSchedulerConfig.put(
                "sql-gateway.endpoint.rest.port",
                String.valueOf(SQL_GATEWAY_REST_ENDPOINT_EXTENSION.getTargetPort()));

        // Session conf for testing purpose
        Map<String, String> testConf = new HashMap<>();
        testConf.put("k1", "v1");
        testConf.put("k2", "v2");

        defaultSessionEnvironment =
                SessionEnvironment.newBuilder()
                        .addSessionConfig(catalogStoreOptions)
                        .addSessionConfig(workflowSchedulerConfig)
                        .addSessionConfig(testConf)
                        .setSessionEndpointVersion(new EndpointVersion() {})
                        .build();
    }

    @BeforeEach
    void before(@InjectClusterClient RestClusterClient<?> injectClusterClient) throws Exception {
        String randomStr = String.valueOf(COUNTER.incrementAndGet());
        // initialize warehouse path with random uuid
        Path fileCatalogPath = baseCatalogPath.resolve(randomStr);
        Files.createDirectory(fileCatalogPath);

        paimonWarehousePath = fileCatalogPath.toString();
        paimonCatalogName = TEST_CATALOG_PREFIX + randomStr;
        // initialize session handle, create paimon catalog and register it to catalog
        // store
        sessionHandle = initializeSession();

        // init rest cluster client
        restClusterClient = injectClusterClient;
    }

    @AfterEach
    void after() throws Exception {
        Set<TableInfo> tableInfos =
                service.listTables(
                        sessionHandle,
                        paimonCatalogName,
                        TEST_DEFAULT_DATABASE,
                        Collections.singleton(CatalogBaseTable.TableKind.TABLE));

        // drop all materialized tables
        for (TableInfo tableInfo : tableInfos) {
            ResolvedCatalogBaseTable<?> resolvedTable =
                    service.getTable(sessionHandle, tableInfo.getIdentifier());
            if (CatalogBaseTable.TableKind.MATERIALIZED_TABLE == resolvedTable.getTableKind()) {
                stopRefreshJob((ResolvedCatalogMaterializedTable) resolvedTable);
                String dropTableDDL =
                        String.format(
                                "DROP MATERIALIZED TABLE %s",
                                tableInfo.getIdentifier().asSerializableString());
                OperationHandle dropTableHandle;
                dropTableHandle =
                        service.executeStatement(
                                sessionHandle, dropTableDDL, -1, new Configuration());
                awaitOperationTermination(service, sessionHandle, dropTableHandle);
            }
        }
    }

    /**
     * Cancels the refresh job of an activated continuous table and waits until it has stopped. DROP
     * MATERIALIZED TABLE cancels the job too, but drops the table without waiting for it, and a job
     * that still writes can make the deletion of the table directory fail.
     */
    private void stopRefreshJob(ResolvedCatalogMaterializedTable materializedTable)
            throws Exception {
        if (materializedTable.getRefreshMode() != CatalogMaterializedTable.RefreshMode.CONTINUOUS
                || materializedTable.getRefreshStatus()
                        != CatalogMaterializedTable.RefreshStatus.ACTIVATED) {
            return;
        }
        JobID refreshJobId = refreshJobId(materializedTable);
        if (!restClusterClient.getJobStatus(refreshJobId).get().isGloballyTerminalState()) {
            restClusterClient.cancel(refreshJobId).get();
        }
        CommonTestUtils.waitUtil(
                () -> {
                    try {
                        return restClusterClient
                                .getJobStatus(refreshJobId)
                                .get()
                                .isGloballyTerminalState();
                    } catch (Exception e) {
                        return false;
                    }
                },
                Duration.ofSeconds(60),
                Duration.ofMillis(100),
                "The refresh job did not stop.");
    }

    @Test
    void testCreateMaterializedTableInContinuousMode() throws Exception {
        String materializedTableDDL =
                "CREATE MATERIALIZED TABLE users_shops"
                        + " PARTITIONED BY (ds)\n"
                        + " WITH(\n"
                        + "   'format' = 'debezium-json'\n"
                        + " )\n"
                        + " FRESHNESS = INTERVAL '30' SECOND\n"
                        + " AS SELECT \n"
                        + "  user_id,\n"
                        + "  shop_id,\n"
                        + "  ds,\n"
                        + "  SUM (payment_amount_cents) AS payed_buy_fee_sum,\n"
                        + "  SUM (1) AS pv\n"
                        + " FROM (\n"
                        + "    SELECT user_id, shop_id, DATE_FORMAT(order_created_at, 'yyyy-MM-dd') AS ds, payment_amount_cents FROM datagenSource"
                        + " ) AS tmp\n"
                        + " GROUP BY (user_id, shop_id, ds)";
        OperationHandle materializedTableHandle =
                service.executeStatement(
                        sessionHandle, materializedTableDDL, -1, new Configuration());
        awaitOperationTermination(service, sessionHandle, materializedTableHandle);

        // validate materialized table: schema, refresh mode, refresh status, refresh handler,
        // doesn't check the data because it generates randomly.
        ResolvedCatalogMaterializedTable actualMaterializedTable =
                (ResolvedCatalogMaterializedTable)
                        service.getTable(
                                sessionHandle,
                                ObjectIdentifier.of(
                                        paimonCatalogName, TEST_DEFAULT_DATABASE, "users_shops"));

        // Expected schema
        ResolvedSchema expectedSchema =
                ResolvedSchema.of(
                        Arrays.asList(
                                Column.physical("user_id", DataTypes.BIGINT()),
                                Column.physical("shop_id", DataTypes.BIGINT()),
                                Column.physical("ds", DataTypes.STRING()),
                                Column.physical("payed_buy_fee_sum", DataTypes.BIGINT()),
                                Column.physical("pv", DataTypes.INT().notNull())));

        assertThat(actualMaterializedTable.getResolvedSchema()).isEqualTo(expectedSchema);
        assertThat(actualMaterializedTable.getFreshness()).isEqualTo(Duration.ofSeconds(30));
        assertThat(actualMaterializedTable.getLogicalRefreshMode())
                .isEqualTo(CatalogMaterializedTable.LogicalRefreshMode.AUTOMATIC);
        assertThat(actualMaterializedTable.getRefreshMode())
                .isEqualTo(CatalogMaterializedTable.RefreshMode.CONTINUOUS);
        assertThat(actualMaterializedTable.getRefreshStatus())
                .isEqualTo(CatalogMaterializedTable.RefreshStatus.ACTIVATED);
        assertThat(actualMaterializedTable.getRefreshHandlerDescription()).isNotEmpty();
        assertThat(actualMaterializedTable.getSerializedRefreshHandler()).isNotEmpty();

        ContinuousRefreshHandler activeRefreshHandler =
                ContinuousRefreshHandlerSerializer.INSTANCE.deserialize(
                        actualMaterializedTable.getSerializedRefreshHandler(),
                        getClass().getClassLoader());

        waitUntilAllTasksAreRunning(
                restClusterClient, JobID.fromHexString(activeRefreshHandler.getJobId()));

        // verify the background job is running
        String describeJobDDL = String.format("DESCRIBE JOB '%s'", activeRefreshHandler.getJobId());
        OperationHandle describeJobHandle =
                service.executeStatement(sessionHandle, describeJobDDL, -1, new Configuration());
        awaitOperationTermination(service, sessionHandle, describeJobHandle);
        List<RowData> jobResults = fetchAllResults(service, sessionHandle, describeJobHandle);
        assertThat(jobResults.get(0).getString(2).toString()).isEqualTo("RUNNING");

        // get checkpoint interval
        long checkpointInterval =
                getCheckpointIntervalConfig(restClusterClient, activeRefreshHandler.getJobId());
        assertThat(checkpointInterval).isEqualTo(30 * 1000);
    }

    @Test
    void testAlterMaterializedTableRefresh() throws Exception {
        long timeout = Duration.ofSeconds(20).toMillis();
        long pause = Duration.ofSeconds(2).toMillis();

        List<Row> data = new ArrayList<>();
        data.add(Row.of(1L, 1L, 1L, "2024-01-01"));
        data.add(Row.of(2L, 2L, 2L, "2024-01-02"));
        data.add(Row.of(3L, 3L, 3L, "2024-01-02"));
        createAndVerifyCreateMaterializedTableWithData(
                "my_materialized_table",
                data,
                Collections.singletonMap("ds", "yyyy-MM-dd"),
                CatalogMaterializedTable.RefreshMode.CONTINUOUS);

        // remove the last element
        data.remove(2);

        long currentTime = System.currentTimeMillis();
        String alterStatement =
                "ALTER MATERIALIZED TABLE my_materialized_table REFRESH PARTITION (ds = '2024-01-02')";
        OperationHandle alterHandle =
                service.executeStatement(sessionHandle, alterStatement, -1, new Configuration());
        awaitOperationTermination(service, sessionHandle, alterHandle);
        List<RowData> result = fetchAllResults(service, sessionHandle, alterHandle);
        assertThat(result.size()).isEqualTo(1);
        String jobId = result.get(0).getString(0).toString();

        // 1. verify a new job is created
        verifyRefreshJobCreated(restClusterClient, jobId, currentTime);
        // 2. verify the new job overwrite the data
        try (ExecutionInBatchModeRunner ignored = new ExecutionInBatchModeRunner()) {
            org.apache.paimon.utils.CommonTestUtils.waitUtil(
                    () ->
                            fetchTableData(sessionHandle, "SELECT * FROM my_materialized_table")
                                            .size()
                                    == data.size(),
                    Duration.ofMillis(timeout),
                    Duration.ofMillis(pause),
                    "Failed to verify the data in materialized table.");
            assertThat(
                            fetchTableData(
                                            sessionHandle,
                                            "SELECT * FROM my_materialized_table where ds = '2024-01-02'")
                                    .size())
                    .isEqualTo(1);
        }
    }

    @Test
    void testDropMaterializedTable() throws Exception {
        createAndVerifyCreateMaterializedTableWithData(
                "users_shops",
                Collections.emptyList(),
                Collections.emptyMap(),
                CatalogMaterializedTable.RefreshMode.FULL);

        JobKey jobKey =
                JobKey.jobKey(
                        "quartz_job_"
                                + ObjectIdentifier.of(
                                                paimonCatalogName,
                                                TEST_DEFAULT_DATABASE,
                                                "users_shops")
                                        .asSerializableString(),
                        "default_group");
        EmbeddedQuartzScheduler embeddedWorkflowScheduler =
                SQL_GATEWAY_REST_ENDPOINT_EXTENSION
                        .getSqlGatewayRestEndpoint()
                        .getQuartzScheduler();

        // verify refresh workflow is created
        assertThat(embeddedWorkflowScheduler.getQuartzScheduler().checkExists(jobKey)).isTrue();

        // Drop materialized table using drop table statement
        String dropTableUsingMaterializedTableDDL = "DROP TABLE users_shops";
        OperationHandle dropTableUsingMaterializedTableHandle =
                service.executeStatement(
                        sessionHandle, dropTableUsingMaterializedTableDDL, -1, new Configuration());

        assertThatThrownBy(
                        () ->
                                awaitOperationTermination(
                                        service,
                                        sessionHandle,
                                        dropTableUsingMaterializedTableHandle))
                .rootCause()
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        String.format(
                                "Table with identifier '%s' does not exist.",
                                ObjectIdentifier.of(
                                                paimonCatalogName,
                                                TEST_DEFAULT_DATABASE,
                                                "users_shops")
                                        .asSummaryString()));

        // drop materialized table
        String dropMaterializedTableDDL = "DROP MATERIALIZED TABLE IF EXISTS users_shops";
        OperationHandle dropMaterializedTableHandle =
                service.executeStatement(
                        sessionHandle, dropMaterializedTableDDL, -1, new Configuration());
        awaitOperationTermination(service, sessionHandle, dropMaterializedTableHandle);

        // verify materialized table metadata is removed
        assertThatThrownBy(
                        () ->
                                service.getTable(
                                        sessionHandle,
                                        ObjectIdentifier.of(
                                                paimonCatalogName,
                                                TEST_DEFAULT_DATABASE,
                                                "users_shops")))
                .isInstanceOf(SqlGatewayException.class)
                .hasMessageContaining("Failed to getTable.");

        // verify refresh workflow is removed
        assertThat(embeddedWorkflowScheduler.getQuartzScheduler().checkExists(jobKey)).isFalse();
    }

    @ParameterizedTest(name = "table of an older Flink version: {0}")
    @ValueSource(booleans = {false, true})
    @EnabledIf("supportsCreateOrAlterMaterializedTable")
    @Timeout(180)
    void testCreateOrAlterMaterializedTableTwice(boolean ofOlderFlink, @TempDir Path savepointDir)
            throws Exception {
        createOrAlterMaterializedTableTwice(
                savepointDir, createOrAlterUserAmounts("", USER_AMOUNTS_QUERY), ofOlderFlink);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                " (CONSTRAINT pk_named PRIMARY KEY (user_id) NOT ENFORCED)",
                " DISTRIBUTED BY HASH (user_id) INTO 4 BUCKETS",
                " WITH ('connector' = 'paimon')"
            })
    @EnabledIf("supportsCreateOrAlterMaterializedTable")
    @Timeout(180)
    void testCreateOrAlterMaterializedTableTwiceWithClauseThatIsNotStored(
            String clause, @TempDir Path savepointDir) throws Exception {
        // Paimon stores neither the name of a primary key constraint nor a distribution. The
        // column of a primary key must not be null.
        createOrAlterMaterializedTableTwice(
                savepointDir, createOrAlterUserAmounts(clause, USER_AMOUNTS_NOT_NULL_QUERY), false);
    }

    // If the statement has a column list, Flink compares it with the stored columns, including
    // whether a column can be null. Paimon stores a column of the option primary-key as NOT NULL,
    // unless primary-key.nullable is set.
    @ParameterizedTest(name = "[{index}]")
    @MethodSource("statementsWithPrimaryKeyOption")
    @EnabledIf("supportsCreateOrAlterMaterializedTable")
    @Timeout(180)
    void testCreateOrAlterMaterializedTableTwiceWithPrimaryKeyOption(
            String statement, @TempDir Path savepointDir) throws Exception {
        createOrAlterMaterializedTableTwice(savepointDir, statement, false);
    }

    @SuppressWarnings("unused")
    static List<String> statementsWithPrimaryKeyOption() {
        return Arrays.asList(
                createOrAlterUserAmounts(" WITH ('primary-key' = 'user_id')", USER_AMOUNTS_QUERY),
                createOrAlterUserAmounts(
                        " (user_id BIGINT NOT NULL, amount BIGINT)"
                                + " WITH ('primary-key' = 'user_id')",
                        USER_AMOUNTS_NOT_NULL_QUERY),
                createOrAlterUserAmounts(
                        " (user_id BIGINT, amount BIGINT)"
                                + " WITH ('primary-key' = 'user_id', 'primary-key.nullable' = 'true')",
                        USER_AMOUNTS_QUERY));
    }

    // Flink starts the refresh job of a statement that runs again from the beginning, so the job
    // writes the rows of the query again.
    @Test
    @EnabledIf("supportsCreateOrAlterMaterializedTable")
    @Timeout(180)
    void testCreateOrAlterMaterializedTableTwiceWritesRowsAgain(@TempDir Path savepointDir)
            throws Exception {
        setSavepointDir(sessionHandle, savepointDir);
        executeStatement("CREATE TABLE orders (user_id BIGINT, amount BIGINT)");
        service.configureSession(sessionHandle, "SET 'table.dml-sync' = 'true'", -1);
        try (ExecutionInBatchModeRunner ignore = new ExecutionInBatchModeRunner()) {
            executeStatement("INSERT INTO orders VALUES (1, 10), (2, 20)");
        }
        service.configureSession(sessionHandle, "SET 'table.dml-sync' = 'false'", -1);
        String statement =
                "CREATE OR ALTER MATERIALIZED TABLE user_amounts"
                        + " FRESHNESS = INTERVAL '1' SECOND AS SELECT user_id, amount FROM orders";

        executeStatement(statement);
        awaitUserIds(1L, 2L);

        executeStatement(statement);
        // the table has no primary key, so it has every row twice now
        awaitUserIds(1L, 1L, 2L, 2L);
        suspendUserAmounts();
    }

    @ParameterizedTest(name = "table of an older Flink version: {0}")
    @ValueSource(booleans = {false, true})
    @EnabledIf("supportsCreateOrAlterMaterializedTable")
    @Timeout(180)
    void testCreateOrAlterWithQueryWhoseJobCannotStart(
            boolean ofOlderFlink, @TempDir Path savepointDir) throws Exception {
        String statement = createOrAlterUserAmounts("", USER_AMOUNTS_QUERY);
        Map<String, String> createdQueries =
                createUserAmounts(savepointDir, statement, ofOlderFlink);
        Map<String, String> oldQueries = storedQueries();

        // The changed query has the columns of the table. Streaming mode cannot sort by amount, so
        // its refresh job fails to start. Flink then calls the catalog with the table as it was
        // before and starts the old job again.
        String changedStatement =
                createOrAlterUserAmounts("", USER_AMOUNTS_QUERY + " ORDER BY amount");
        assertThatThrownBy(() -> executeStatement(changedStatement))
                .rootCause()
                .hasMessage("Sort on a non-time-attribute field is not supported.");
        awaitRefreshJob();
        assertThat(storedQueries()).isEqualTo(oldQueries);

        // the statement of the table is still accepted
        executeStatement(statement);
        awaitRefreshJob();
        assertThat(storedQueries()).hasSize(2).isEqualTo(createdQueries);
        suspendUserAmounts();
    }

    @Test
    @EnabledIf("supportsCreateOrAlterMaterializedTable")
    @Timeout(180)
    void testCreateOrAlterWithOtherChangeIsNotSupported(@TempDir Path savepointDir)
            throws Exception {
        Map<String, String> createdQueries =
                createUserAmounts(
                        savepointDir, createOrAlterUserAmounts("", USER_AMOUNTS_QUERY), false);

        // A statement that changes more than the query, here the columns, is not supported.
        // Nothing of it is stored. Flink has stopped the refresh job before it calls the catalog,
        // and the table stays suspended.
        assertThatThrownBy(
                        () ->
                                executeStatement(
                                        createOrAlterUserAmounts(
                                                "", USER_AMOUNTS_AND_COUNTS_QUERY)))
                .rootCause()
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageStartingWith("Change is not supported: ");
        assertThat(userAmounts().getRefreshStatus())
                .isEqualTo(CatalogMaterializedTable.RefreshStatus.SUSPENDED);
        assertThat(userAmounts().getResolvedSchema().getColumnNames())
                .containsExactly("user_id", "amount");
        assertThat(storedQueries()).isEqualTo(createdQueries);

        executeStatement("ALTER MATERIALIZED TABLE user_amounts RESUME");
        awaitRefreshJob();
        suspendUserAmounts();
    }

    @Test
    @EnabledIf("supportsCreateOrAlterMaterializedTable")
    @Timeout(180)
    void testCreateOrAlterInSessionThatLoadedTableBefore(@TempDir Path savepointDir)
            throws Exception {
        String statement = createOrAlterUserAmounts("", USER_AMOUNTS_QUERY);
        createUserAmounts(savepointDir, statement, false);
        suspendUserAmounts();

        // a second session, with its own catalog object, loads the suspended table
        SessionHandle otherSession = useCatalog(service.openSession(defaultSessionEnvironment));
        setSavepointDir(otherSession, savepointDir);
        assertThat(userAmounts(otherSession).getRefreshStatus())
                .isEqualTo(CatalogMaterializedTable.RefreshStatus.SUSPENDED);

        // the first session resumes the table
        executeStatement("ALTER MATERIALIZED TABLE user_amounts RESUME");
        awaitRefreshJob();
        JobID resumedJobId = refreshJobId();

        // The second session has to see that the table is refreshed. Its statement then stops
        // the job of the first session and starts a new one.
        executeStatement(otherSession, statement);
        assertThat(restClusterClient.getJobStatus(resumedJobId).get())
                .isEqualTo(JobStatus.FINISHED);
        awaitRefreshJob();
        assertThat(refreshJobId()).isNotEqualTo(resumedJobId);
        suspendUserAmounts();
    }

    /** Flink parses CREATE OR ALTER MATERIALIZED TABLE since 2.3. */
    @SuppressWarnings("unused")
    static boolean supportsCreateOrAlterMaterializedTable() {
        return MaterializedTableUtils.supportsCreateOrAlter();
    }

    private static String createOrAlterUserAmounts(String clause, String query) {
        return "CREATE OR ALTER MATERIALIZED TABLE user_amounts"
                + clause
                + " FRESHNESS = INTERVAL '30' SECOND AS "
                + query;
    }

    /**
     * Applies the same CREATE OR ALTER MATERIALIZED TABLE statement twice. The second time Flink
     * 2.3 stops the refresh job, sends the catalog what differs between the statement and the
     * table, and starts a new refresh job.
     */
    private void createOrAlterMaterializedTableTwice(
            Path savepointDir, String statement, boolean ofOlderFlink) throws Exception {
        Map<String, String> createdQueries =
                createUserAmounts(savepointDir, statement, ofOlderFlink);

        executeStatement(statement);

        // the table is refreshed again and has the two queries that the first statement stored
        awaitRefreshJob();
        assertThat(storedQueries()).hasSize(2).isEqualTo(createdQueries);
        suspendUserAmounts();
    }

    /**
     * Creates the materialized table user_amounts and waits for its refresh job. Returns the
     * original and the definition query that the statement stored.
     */
    private Map<String, String> createUserAmounts(
            Path savepointDir, String statement, boolean ofOlderFlink) throws Exception {
        setSavepointDir(sessionHandle, savepointDir);
        executeStatement(statement);

        Map<String, String> createdQueries = storedQueries();
        if (ofOlderFlink) {
            // A table that was created through Flink 2.0 or 2.1 has only the definition query, and
            // that names the source table without an alias.
            String definitionQuery = createdQueries.get(MATERIALIZED_TABLE_DEFINITION_QUERY.key());
            String olderDefinitionQuery = definitionQuery.replace(" AS `datagenSource`", "");
            assertThat(olderDefinitionQuery).isNotEqualTo(definitionQuery);
            try (Catalog catalog = paimonCatalog()) {
                catalog.alterTable(
                        USER_AMOUNTS,
                        Arrays.asList(
                                SchemaChange.removeOption(MATERIALIZED_TABLE_ORIGINAL_QUERY.key()),
                                SchemaChange.setOption(
                                        MATERIALIZED_TABLE_DEFINITION_QUERY.key(),
                                        olderDefinitionQuery)),
                        false);
            }
            assertThat(storedQueries())
                    .isEqualTo(
                            Collections.singletonMap(
                                    MATERIALIZED_TABLE_DEFINITION_QUERY.key(),
                                    olderDefinitionQuery));
        }
        waitUntilAllTasksAreRunning(restClusterClient, refreshJobId());
        return createdQueries;
    }

    /** Flink stops a refresh job with a savepoint. */
    private void setSavepointDir(SessionHandle session, Path savepointDir) {
        service.configureSession(
                session,
                String.format(
                        "SET 'execution.checkpointing.savepoint-dir' = 'file://%s'", savepointDir),
                -1);
    }

    private void executeStatement(String statement) throws Exception {
        executeStatement(sessionHandle, statement);
    }

    private void executeStatement(SessionHandle session, String statement) throws Exception {
        OperationHandle handle =
                service.executeStatement(session, statement, -1, new Configuration());
        awaitOperationTermination(service, session, handle);
    }

    /** Waits until the refresh job of the activated materialized table user_amounts runs. */
    private void awaitRefreshJob() throws Exception {
        JobID refreshJobId = refreshJobId();
        waitUntilAllTasksAreRunning(restClusterClient, refreshJobId);
        assertThat(restClusterClient.getJobStatus(refreshJobId).get()).isEqualTo(JobStatus.RUNNING);
    }

    /**
     * Suspends the materialized table user_amounts. Flink stops the refresh job with a savepoint,
     * so a case ends without a running job.
     */
    private void suspendUserAmounts() throws Exception {
        JobID refreshJobId = refreshJobId();
        executeStatement("ALTER MATERIALIZED TABLE user_amounts SUSPEND");
        assertThat(restClusterClient.getJobStatus(refreshJobId).get())
                .isEqualTo(JobStatus.FINISHED);
    }

    /** The refresh job of the materialized table user_amounts, which has to be activated. */
    private JobID refreshJobId() throws Exception {
        ResolvedCatalogMaterializedTable materializedTable = userAmounts();
        assertThat(materializedTable.getRefreshStatus())
                .isEqualTo(CatalogMaterializedTable.RefreshStatus.ACTIVATED);
        return refreshJobId(materializedTable);
    }

    /** The refresh job that the refresh handler of a continuous materialized table names. */
    private JobID refreshJobId(ResolvedCatalogMaterializedTable materializedTable)
            throws Exception {
        ContinuousRefreshHandler refreshHandler =
                ContinuousRefreshHandlerSerializer.INSTANCE.deserialize(
                        materializedTable.getSerializedRefreshHandler(),
                        getClass().getClassLoader());
        return JobID.fromHexString(refreshHandler.getJobId());
    }

    /** The materialized table user_amounts as the session of the test sees it. */
    private ResolvedCatalogMaterializedTable userAmounts() {
        return userAmounts(sessionHandle);
    }

    private ResolvedCatalogMaterializedTable userAmounts(SessionHandle session) {
        return (ResolvedCatalogMaterializedTable)
                service.getTable(
                        session,
                        ObjectIdentifier.of(
                                paimonCatalogName, TEST_DEFAULT_DATABASE, "user_amounts"));
    }

    /** Waits until the materialized table user_amounts has rows with exactly these user ids. */
    private void awaitUserIds(Long... userIds) throws Exception {
        CommonTestUtils.waitUtil(
                () -> {
                    try (ExecutionInBatchModeRunner ignore = new ExecutionInBatchModeRunner()) {
                        return fetchTableData(sessionHandle, "SELECT user_id FROM user_amounts")
                                .stream()
                                .map(row -> row.getLong(0))
                                .sorted()
                                .collect(Collectors.toList())
                                .equals(Arrays.asList(userIds));
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                },
                Duration.ofSeconds(60),
                Duration.ofSeconds(1),
                "The materialized table does not have the rows " + Arrays.toString(userIds));
    }

    /** The original and the definition query that are stored for the table user_amounts. */
    private Map<String, String> storedQueries() throws Exception {
        try (Catalog catalog = paimonCatalog()) {
            Map<String, String> queries = new HashMap<>(catalog.getTable(USER_AMOUNTS).options());
            queries.keySet()
                    .retainAll(
                            Arrays.asList(
                                    MATERIALIZED_TABLE_ORIGINAL_QUERY.key(),
                                    MATERIALIZED_TABLE_DEFINITION_QUERY.key()));
            return queries;
        }
    }

    /** A Paimon catalog on the warehouse of the test, apart from the one of the session. */
    private Catalog paimonCatalog() {
        Options options = new Options();
        options.setString("warehouse", paimonWarehousePath);
        return CatalogFactory.createCatalog(CatalogContext.create(options));
    }

    private long getCheckpointIntervalConfig(RestClusterClient<?> restClusterClient, String jobId)
            throws Exception {
        CheckpointConfigInfo checkpointConfigInfo =
                sendJobRequest(
                        restClusterClient,
                        CheckpointConfigHeaders.getInstance(),
                        EmptyRequestBody.getInstance(),
                        jobId);
        return RestMapperUtils.getStrictObjectMapper()
                .readTree(
                        RestMapperUtils.getStrictObjectMapper()
                                .writeValueAsString(checkpointConfigInfo))
                .get("interval")
                .asLong();
    }

    private static <M extends JobMessageParameters, R extends RequestBody, P extends ResponseBody>
            P sendJobRequest(
                    RestClusterClient<?> restClusterClient,
                    MessageHeaders<R, P, M> headers,
                    R requestBody,
                    String jobId)
                    throws Exception {
        M jobMessageParameters = headers.getUnresolvedMessageParameters();
        jobMessageParameters.jobPathParameter.resolve(JobID.fromHexString(jobId));

        return restClusterClient
                .sendRequest(headers, jobMessageParameters, requestBody)
                .get(5, TimeUnit.SECONDS);
    }

    private SessionHandle initializeSession() {
        SessionHandle sessionHandle = service.openSession(defaultSessionEnvironment);
        String catalogDDL =
                String.format(
                        "CREATE CATALOG %s\n"
                                + "WITH (\n"
                                + "  'type' = 'paimon',\n"
                                + "  'warehouse' = '%s'"
                                + "  )",
                        paimonCatalogName, paimonWarehousePath);
        service.configureSession(sessionHandle, catalogDDL, -1);
        return useCatalog(sessionHandle);
    }

    /** Uses the catalog of the test in a session and creates the source table there. */
    private SessionHandle useCatalog(SessionHandle sessionHandle) {
        service.configureSession(
                sessionHandle, String.format("USE CATALOG %s", paimonCatalogName), -1);

        // create source table
        String dataGenSource =
                "CREATE TEMPORARY TABLE datagenSource (\n"
                        + "  order_id BIGINT,\n"
                        + "  order_number VARCHAR(20),\n"
                        + "  user_id BIGINT,\n"
                        + "  shop_id BIGINT,\n"
                        + "  product_id BIGINT,\n"
                        + "  status BIGINT,\n"
                        + "  order_type BIGINT,\n"
                        + "  order_created_at TIMESTAMP,\n"
                        + "  payment_amount_cents BIGINT\n"
                        + ")\n"
                        + "WITH (\n"
                        + "  'connector' = 'datagen',\n"
                        + "  'rows-per-second' = '10'\n"
                        + ")";
        service.configureSession(sessionHandle, dataGenSource, -1);
        return sessionHandle;
    }

    public void createAndVerifyCreateMaterializedTableWithData(
            String materializedTableName,
            List<Row> data,
            Map<String, String> partitionFormatter,
            CatalogMaterializedTable.RefreshMode refreshMode)
            throws Exception {
        long timeout = Duration.ofSeconds(20).toMillis();
        long pause = Duration.ofSeconds(2).toMillis();

        String dataId = TestValuesTableFactory.registerData(data);
        String sourceDdl =
                String.format(
                        "CREATE TEMPORARY TABLE IF NOT EXISTS my_source (\n"
                                + "  order_id BIGINT,\n"
                                + "  user_id BIGINT,\n"
                                + "  shop_id BIGINT,\n"
                                + "  order_created_at STRING\n"
                                + ")\n"
                                + "WITH (\n"
                                + "  'connector' = 'values',\n"
                                + "  'bounded' = 'true',\n"
                                + "  'data-id' = '%s'\n"
                                + ")",
                        dataId);
        OperationHandle sourceHandle =
                service.executeStatement(sessionHandle, sourceDdl, -1, new Configuration());
        awaitOperationTermination(service, sessionHandle, sourceHandle);

        String partitionFields =
                partitionFormatter != null && !partitionFormatter.isEmpty()
                        ? partitionFormatter.entrySet().stream()
                                .map(
                                        e ->
                                                String.format(
                                                        "'partition.fields.%s.date-formatter' = '%s'",
                                                        e.getKey(), e.getValue()))
                                .collect(Collectors.joining(",\n", "", ",\n"))
                        : "\n";
        String materializedTableDDL =
                String.format(
                        "CREATE MATERIALIZED TABLE %s"
                                + " PARTITIONED BY (ds)\n"
                                + " WITH(\n"
                                + "    %s"
                                + "   'format' = 'debezium-json'\n"
                                + " )\n"
                                + " FRESHNESS = INTERVAL '30' SECOND\n"
                                + " REFRESH_MODE = %s\n"
                                + " AS SELECT \n"
                                + "  user_id,\n"
                                + "  shop_id,\n"
                                + "  ds,\n"
                                + "  COUNT(order_id) AS order_cnt\n"
                                + " FROM (\n"
                                + "    SELECT user_id, shop_id, order_created_at AS ds, order_id FROM my_source"
                                + " ) AS tmp\n"
                                + " GROUP BY (user_id, shop_id, ds)",
                        materializedTableName, partitionFields, refreshMode.toString());

        OperationHandle materializedTableHandle =
                service.executeStatement(
                        sessionHandle, materializedTableDDL, -1, new Configuration());
        awaitOperationTermination(service, sessionHandle, materializedTableHandle);
        try (ExecutionInBatchModeRunner ignore = new ExecutionInBatchModeRunner()) {
            // verify data exists in materialized table
            CommonTestUtils.waitUtil(
                    () ->
                            fetchTableData(
                                                    sessionHandle,
                                                    String.format(
                                                            "SELECT * FROM %s",
                                                            materializedTableName))
                                            .size()
                                    == data.size(),
                    Duration.ofMillis(timeout),
                    Duration.ofMillis(pause),
                    "Failed to verify the data in materialized table.");
        }
    }

    /**
     * A helper runner to wrap code with try-with-resource clause. All session execution will be
     * executed in flink batch runtime mode.
     */
    protected class ExecutionInBatchModeRunner implements AutoCloseable {
        private final String oldMode;

        ExecutionInBatchModeRunner() {
            this.oldMode = service.getSessionConfig(sessionHandle).get("execution.runtime-mode");
            service.configureSession(sessionHandle, "SET 'execution.runtime-mode' = 'batch'", -1);
        }

        @Override
        public void close() throws Exception {
            if (oldMode != null) {
                service.configureSession(
                        sessionHandle,
                        String.format("SET 'execution.runtime-mode' = '%s'", oldMode),
                        -1);
            }
        }
    }

    public List<RowData> fetchTableData(SessionHandle sessionHandle, String query) {
        Configuration configuration = new Configuration();
        OperationHandle queryHandle =
                service.executeStatement(sessionHandle, query, -1, configuration);

        return fetchAllResults(service, sessionHandle, queryHandle);
    }

    public void verifyRefreshJobCreated(
            RestClusterClient<?> restClusterClient, String jobId, long startTime) throws Exception {
        long timeout = Duration.ofSeconds(20).toMillis();
        long pause = Duration.ofSeconds(2).toMillis();

        // 1. verify a new job is created
        Optional<JobStatusMessage> job =
                restClusterClient.listJobs().get(timeout, TimeUnit.MILLISECONDS).stream()
                        .filter(j -> j.getJobId().toString().equals(jobId))
                        .findFirst();
        assertThat(job).isPresent();
        assertThat(job.get().getStartTime()).isGreaterThan(startTime);

        // 2. verify the new job is a batch job
        JobDetailsInfo jobDetailsInfo =
                restClusterClient
                        .getJobDetails(JobID.fromHexString(jobId))
                        .get(timeout, TimeUnit.MILLISECONDS);
        assertThat(jobDetailsInfo.getJobType()).isEqualTo(JobType.BATCH);

        // 3. verify the new job is finished
        CommonTestUtils.waitUtil(
                () -> {
                    try {
                        return JobStatus.FINISHED.equals(
                                restClusterClient
                                        .getJobStatus(JobID.fromHexString(jobId))
                                        .get(5, TimeUnit.SECONDS));
                    } catch (Exception ignored) {
                    }
                    return false;
                },
                Duration.ofMillis(timeout),
                Duration.ofMillis(pause),
                "Failed to verify whether the job is finished.");
    }
}
