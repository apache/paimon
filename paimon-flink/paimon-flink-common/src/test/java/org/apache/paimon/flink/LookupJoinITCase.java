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

import org.apache.paimon.data.BlobDescriptor;
import org.apache.paimon.flink.FlinkConnectorOptions.LookupCacheMode;
import org.apache.paimon.utils.BlockingIterator;

import org.apache.flink.table.api.config.TableConfigOptions;
import org.apache.flink.table.planner.factories.TestValuesTableFactory;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * ITCase for lookup join planner and runtime wiring.
 *
 * <p>Lookup cache semantics such as projection, filtering, refresh, sequence handling, and backend
 * compatibility belong in the direct tests under {@code org.apache.paimon.flink.lookup}. Keep this
 * suite focused on behavior which requires a SQL planner or a running Flink job.
 */
public class LookupJoinITCase extends CatalogITCaseBase {

    @Override
    public List<String> ddl() {
        return Collections.singletonList("CREATE TABLE T (i INT, `proctime` AS PROCTIME())");
    }

    @Override
    protected int defaultParallelism() {
        return 1;
    }

    private void initTable(LookupCacheMode cacheMode) {
        String dim =
                "CREATE TABLE DIM (i INT PRIMARY KEY NOT ENFORCED, j INT, k1 INT, k2 INT) WITH"
                        + " ('continuous.discovery-interval'='1 ms' %s)";
        String partitioned =
                "CREATE TABLE PARTITIONED_DIM (i INT, j INT, k1 INT, k2 INT, PRIMARY KEY (i, j) NOT ENFORCED)"
                        + "PARTITIONED BY (`i`) WITH ('continuous.discovery-interval'='1 ms' %s)";

        String fullOption = ", 'lookup.cache' = 'full'";
        String lruOption = ", 'changelog-producer'='lookup'";
        String memoryOption = ", 'lookup.cache' = 'memory'";

        switch (cacheMode) {
            case FULL:
                tEnv.executeSql(String.format(dim, fullOption));
                tEnv.executeSql(String.format(partitioned, fullOption));
                break;
            case AUTO:
                tEnv.executeSql(String.format(dim, lruOption));
                tEnv.executeSql(String.format(partitioned, lruOption));
                break;
            case MEMORY:
                tEnv.executeSql(String.format(dim, memoryOption));
                tEnv.executeSql(String.format(partitioned, memoryOption));
                break;
            default:
                throw new UnsupportedOperationException();
        }
    }

    @Test
    public void testLookupEmptyTable() throws Exception {
        initTable(LookupCacheMode.AUTO);
        String query =
                "SELECT T.i, D.j, D.k1, D.k2 FROM T LEFT JOIN DIM for system_time as of T.proctime AS D ON T.i = D.i";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());

        sql("INSERT INTO T VALUES (1), (2), (3)");

        List<Row> result = iterator.collect(3);
        assertThat(result)
                .containsExactlyInAnyOrder(
                        Row.of(1, null, null, null),
                        Row.of(2, null, null, null),
                        Row.of(3, null, null, null));

        sql("INSERT INTO DIM VALUES (1, 11, 111, 1111), (2, 22, 222, 2222)");
        Thread.sleep(2000); // wait refresh
        sql("INSERT INTO T VALUES (1), (2), (4)");
        result = iterator.collect(3);
        assertThat(result)
                .containsExactlyInAnyOrder(
                        Row.of(1, 11, 111, 1111),
                        Row.of(2, 22, 222, 2222),
                        Row.of(4, null, null, null));
        iterator.close();
    }

    @Test
    public void testLookupClusteringTable() throws Exception {
        sql(
                "CREATE TABLE CLUSTERING_DIM (i INT PRIMARY KEY NOT ENFORCED, j INT) WITH ("
                        + "'bucket' = '1', "
                        + "'deletion-vectors.enabled' = 'true', "
                        + "'pk-clustering-override' = 'true', "
                        + "'clustering.columns' = 'j', "
                        + "'continuous.discovery-interval' = '1 ms')");
        // the clustering order is the reverse of the primary key order
        sql("INSERT INTO CLUSTERING_DIM VALUES (1, 30), (2, 20), (3, 10)");

        String query =
                "SELECT T.i, D.j FROM T LEFT JOIN CLUSTERING_DIM FOR SYSTEM_TIME AS OF T.proctime AS D "
                        + "ON T.i = D.i";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());

        sql("INSERT INTO T VALUES (1), (2), (3)");
        assertThat(iterator.collect(3))
                .containsExactlyInAnyOrder(Row.of(1, 30), Row.of(2, 20), Row.of(3, 10));

        sql("INSERT INTO CLUSTERING_DIM VALUES (2, 5), (4, 40)");
        sql("DELETE FROM CLUSTERING_DIM WHERE i = 3");
        Thread.sleep(2000); // wait refresh
        sql("INSERT INTO T VALUES (1), (2), (3), (4)");
        assertThat(iterator.collect(4))
                .containsExactlyInAnyOrder(
                        Row.of(1, 30), Row.of(2, 5), Row.of(3, null), Row.of(4, 40));
        iterator.close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testLookupJoinDeletionPropagationAfterCompaction(boolean fullCompaction)
            throws Exception {
        sql(
                "CREATE TABLE AGG_DIM (i INT PRIMARY KEY NOT ENFORCED, cnt BIGINT) WITH ("
                        + "'merge-engine' = 'aggregation', "
                        + "'fields.cnt.aggregate-function' = 'sum', "
                        + "'aggregation.remove-record-on-delete' = 'true', "
                        + "'force-lookup' = 'true', "
                        + "'changelog-producer' = 'none', "
                        + "'lookup.cache' = 'full', "
                        + "'continuous.discovery-interval' = '1 ms')");
        sql("INSERT INTO AGG_DIM VALUES (1, 10), (2, 20)");

        String query =
                "SELECT T.i, D.cnt FROM T LEFT JOIN AGG_DIM FOR SYSTEM_TIME AS OF T.proctime AS D "
                        + "ON T.i = D.i";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());

        sql("INSERT INTO T VALUES (1), (2)");
        assertThat(iterator.collect(2)).containsExactlyInAnyOrder(Row.of(1, 10L), Row.of(2, 20L));

        if (fullCompaction) {
            // keep the delete in level 0, then a full compaction drops the row, which then
            // only exists in the files before the compaction
            sql("ALTER TABLE AGG_DIM SET ('write-only' = 'true')");
            sql("DELETE FROM AGG_DIM WHERE i = 1");
            // wait for the compaction job
            tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
            sql("CALL sys.compact(`table` => 'default.AGG_DIM')");
            assertThat(sql("SELECT level, record_count FROM `AGG_DIM$files`"))
                    .containsExactly(Row.of(5, 1L));
        } else {
            // the delete job compacts into an intermediate level and keeps the delete record
            sql("DELETE FROM AGG_DIM WHERE i = 1");
        }
        Thread.sleep(2000); // wait compact-delta refresh

        sql("INSERT INTO T VALUES (1), (2)");
        assertThat(iterator.collect(2)).containsExactlyInAnyOrder(Row.of(1, null), Row.of(2, 20L));
        iterator.close();
    }

    @ParameterizedTest
    @ValueSource(strings = {"full", "memory"})
    public void testLookupJoinBySecondaryKeyAfterKeyOnlyDelete(String cacheMode) throws Exception {
        sql(
                "CREATE TABLE SEC_DIM (k INT PRIMARY KEY NOT ENFORCED, f1 INT, f2 INT) WITH ("
                        + "'merge-engine' = 'partial-update', "
                        + "'fields.f2.sequence-group' = 'f1', "
                        + "'partial-update.remove-record-on-sequence-group' = 'f2', "
                        + "'force-lookup' = 'true', "
                        + "'changelog-producer' = 'none', "
                        + "'lookup.cache' = '%s', "
                        + "'continuous.discovery-interval' = '1 ms')",
                cacheMode);
        sql("INSERT INTO SEC_DIM VALUES (1, 11, 1)");

        String query =
                "SELECT T.i, D.k, D.f2 FROM T LEFT JOIN SEC_DIM FOR SYSTEM_TIME AS OF T.proctime AS D "
                        + "ON T.i = D.f1";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());

        sql("INSERT INTO T VALUES (11)");
        assertThat(iterator.collect(1)).containsExactly(Row.of(11, 1, 1));

        // a sequence-group delete that carries no value of the join key f1
        String dataId =
                TestValuesTableFactory.registerData(
                        Collections.singletonList(Row.ofKind(RowKind.DELETE, 1, null, 2)));
        sEnv.executeSql(
                String.format(
                        "CREATE TEMPORARY TABLE SEC_DELETE (k INT, f1 INT, f2 INT) WITH ("
                                + "'connector' = 'values', 'bounded' = 'true', "
                                + "'data-id' = '%s', 'changelog-mode' = 'I,D')",
                        dataId));
        sEnv.executeSql("INSERT INTO SEC_DIM SELECT * FROM SEC_DELETE").await();
        // the delete record is kept in an intermediate level, so the refresh reads it
        assertThat(sql("SELECT level, record_count FROM `SEC_DIM$files`"))
                .containsExactlyInAnyOrder(Row.of(4, 1L), Row.of(5, 1L));
        Thread.sleep(2000); // wait compact-delta refresh

        sql("INSERT INTO T VALUES (11)");
        assertThat(iterator.collect(1)).containsExactly(Row.of(11, null, null));

        // reinsert the key with another value of f1
        sql("INSERT INTO SEC_DIM VALUES (1, 22, 3)");
        Thread.sleep(2000); // wait compact-delta refresh

        sql("INSERT INTO T VALUES (11), (22)");
        assertThat(iterator.collect(2))
                .containsExactlyInAnyOrder(Row.of(11, null, null), Row.of(22, 1, 3));
        iterator.close();
    }

    @Test
    public void testLookupIgnoreScanOptions() throws Exception {
        sql(
                "CREATE TABLE d (\n"
                        + "  pt INT,\n"
                        + "  id INT,\n"
                        + "  data STRING,\n"
                        + "  PRIMARY KEY (pt, id) NOT ENFORCED\n"
                        + ") PARTITIONED BY (pt) WITH ( 'bucket' = '1', 'continuous.discovery-interval'='1 ms' )");
        sql(
                "CREATE TABLE t1 (\n"
                        + "  pt INT,\n"
                        + "  id INT,\n"
                        + "  data STRING,\n"
                        + "  `proctime` AS PROCTIME(),\n"
                        + "  PRIMARY KEY (pt, id) NOT ENFORCED\n"
                        + ") PARTITIONED BY (pt) with ( 'continuous.discovery-interval'='1 ms' )");

        sql("INSERT INTO d VALUES (1, 1, 'one'), (2, 2, 'two'), (3, 3, 'three')");
        sql("INSERT INTO t1 VALUES (1, 1, 'one'), (2, 2, 'two'), (3, 3, 'three')");

        BlockingIterator<Row, Row> streamIter =
                streamSqlBlockIter(
                        "SELECT T.pt, T.id, T.data, D.pt, D.id, D.data "
                                + "FROM t1 AS T LEFT JOIN d /*+ OPTIONS('lookup.dynamic-partition'='max_pt()', 'scan.snapshot-id'='2', "
                                // just test that black list won't cause exception
                                + " 'lookup.refresh.time-periods-blacklist'='2000-01-01 00:00->2000-01-01 01:00') */ "
                                + "FOR SYSTEM_TIME AS OF T.proctime AS D ON T.id = D.id");

        assertThat(streamIter.collect(3))
                .containsExactlyInAnyOrder(
                        Row.of(1, 1, "one", null, null, null),
                        Row.of(2, 2, "two", null, null, null),
                        Row.of(3, 3, "three", 3, 3, "three"));

        streamIter.close();
    }

    @Test
    public void testLookupUpdateAfterCompoundPredicate() throws Exception {
        sql("CREATE TABLE fact (name STRING, i INT, `proctime` AS PROCTIME())");
        sql(
                "CREATE TABLE dim (i INT PRIMARY KEY NOT ENFORCED, j INT, k1 INT, k2 INT) WITH"
                        + " ('continuous.discovery-interval'='1 ms')");

        String query =
                "SELECT fact.name, fact.i, D.k1, D.k2 FROM fact LEFT JOIN dim for system_time as of fact.proctime AS D ON fact.i = D.j AND D.k1 > 100 AND D.k2>1000";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());

        sql("INSERT INTO dim VALUES (1, 11, 111, 1111)");
        sql("INSERT INTO dim VALUES (2, 11, 111, 1000)");
        sql("INSERT INTO fact VALUES ('a',11)");
        List<Row> result = iterator.collect(1);
        assertThat(result).containsExactlyInAnyOrder(Row.of("a", 11, 111, 1111));

        sql("INSERT INTO dim VALUES (1,11,100,1111)");
        sql("INSERT INTO fact VALUES ('b',11)");
        result = iterator.collect(1);
        assertThat(result).containsExactlyInAnyOrder(Row.of("b", 11, null, null));
        iterator.close();
    }

    @Test
    public void testNonPkLookup() throws Exception {
        initTable(LookupCacheMode.AUTO);
        sql("INSERT INTO DIM VALUES (1, 11, 111, 1111), (2, 22, 222, 2222), (3, 22, 333, 3333)");

        String query =
                "SELECT D.i, T.i, D.k1, D.k2 FROM T LEFT JOIN DIM for system_time as of T.proctime AS D ON T.i = D.j";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());

        sql("INSERT INTO T VALUES (11), (22), (33)");
        List<Row> result = iterator.collect(4);
        assertThat(result)
                .containsExactlyInAnyOrder(
                        Row.of(1, 11, 111, 1111),
                        Row.of(2, 22, 222, 2222),
                        Row.of(3, 22, 333, 3333),
                        Row.of(null, 33, null, null));

        sql("INSERT INTO DIM VALUES (2, 44, 444, 4444), (3, 33, 333, 3333)");
        Thread.sleep(2000); // wait refresh
        sql("INSERT INTO T VALUES (11), (22), (33), (44)");
        result = iterator.collect(4);
        assertThat(result)
                .containsExactlyInAnyOrder(
                        Row.of(1, 11, 111, 1111),
                        Row.of(null, 22, null, null),
                        Row.of(3, 33, 333, 3333),
                        Row.of(2, 44, 444, 4444));

        iterator.close();
    }

    @Test
    public void testLookupPartialUpdateIllegal() {
        sql(
                "CREATE TABLE DIM2 (i INT PRIMARY KEY NOT ENFORCED, j INT, k1 INT, k2 INT) WITH"
                        + " ('merge-engine'='partial-update','continuous.discovery-interval'='1 ms')");
        String query =
                "SELECT T.i, D.j, D.k1, D.k2 FROM T LEFT JOIN DIM2 for system_time as of T.proctime AS D ON T.i = D.i";
        assertThatThrownBy(() -> sEnv.executeSql(query))
                .hasRootCauseMessage(
                        "Partial update streaming"
                                + " reading is not supported. "
                                + "You can use 'lookup' or 'full-compaction' changelog producer to support streaming reading. "
                                + "('input' changelog producer is also supported, but only returns input records.)");
    }

    @Test
    public void testLookupPartialUpdate() throws Exception {
        testLookupPartialUpdate("zstd");
    }

    private void testLookupPartialUpdate(String compression) throws Exception {
        sql(
                "CREATE TABLE DIM2 (i INT PRIMARY KEY NOT ENFORCED, j INT, k1 INT, k2 INT) WITH"
                        + " ('merge-engine'='partial-update',"
                        + " 'changelog-producer'='full-compaction',"
                        + " 'changelog-producer.compaction-interval'='1 s',"
                        + String.format(" 'lookup.cache-spill-compression'='%s',", compression)
                        + " 'continuous.discovery-interval'='10 ms')");
        sql("INSERT INTO DIM2 VALUES (1, CAST(NULL AS INT), 111, CAST(NULL AS INT))");
        String query =
                "SELECT T.i, D.j, D.k1, D.k2 FROM T LEFT JOIN DIM2 for system_time as of T.proctime AS D ON T.i = D.i";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());
        sql("INSERT INTO T VALUES (1)");
        assertThat(iterator.collect(1)).containsExactlyInAnyOrder(Row.of(1, null, 111, null));

        sql("INSERT INTO DIM2 VALUES (1, 11, CAST(NULL AS INT), 1111)");
        Thread.sleep(2000); // wait refresh
        sql("INSERT INTO T VALUES (1)");
        assertThat(iterator.collect(1)).containsExactlyInAnyOrder(Row.of(1, 11, 111, 1111));

        iterator.close();

        sql("DROP TABLE DIM2");
        sql("TRUNCATE TABLE T");
    }

    @Test
    public void testRetryLookup() throws Exception {
        initTable(LookupCacheMode.FULL);
        sql("INSERT INTO DIM VALUES (1, 11, 111, 1111), (2, 22, 222, 2222)");

        String query =
                "SELECT /*+ LOOKUP('table'='D', 'retry-predicate'='lookup_miss',"
                        + " 'retry-strategy'='fixed_delay', 'fixed-delay'='1s','max-attempts'='60') */"
                        + " T.i, D.j, D.k1, D.k2 FROM T LEFT JOIN DIM for system_time as of T.proctime AS D ON T.i = D.i";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());

        sql("INSERT INTO T VALUES (1), (2), (3)");
        Thread.sleep(2000); // wait
        sql("INSERT INTO DIM VALUES (3, 33, 333, 3333)");
        assertThat(iterator.collect(3))
                .containsExactlyInAnyOrder(
                        Row.of(1, 11, 111, 1111),
                        Row.of(2, 22, 222, 2222),
                        Row.of(3, 33, 333, 3333));

        iterator.close();
    }

    @Test
    public void testAsyncRetryLookup() throws Exception {
        initTable(LookupCacheMode.FULL);
        sql("INSERT INTO DIM VALUES (1, 11, 111, 1111), (2, 22, 222, 2222)");

        String query =
                "SELECT /*+ LOOKUP('table'='D', 'retry-predicate'='lookup_miss',"
                        + " 'retry-strategy'='fixed_delay', 'output-mode'='allow_unordered', 'fixed-delay'='500ms','max-attempts'='180') */"
                        + " T.i, D.j, D.k1, D.k2 FROM T LEFT JOIN DIM /*+ OPTIONS('lookup.async'='true') */ for system_time as of T.proctime AS D ON T.i = D.i";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());

        sql("INSERT INTO T VALUES (3)");
        sql("INSERT INTO T VALUES (2)");
        sql("INSERT INTO T VALUES (1)");
        assertThat(iterator.collect(2))
                .containsExactlyInAnyOrder(Row.of(1, 11, 111, 1111), Row.of(2, 22, 222, 2222));

        sql("INSERT INTO DIM VALUES (3, 33, 333, 3333)");
        assertThat(iterator.collect(1, 10, TimeUnit.MINUTES))
                .containsExactlyInAnyOrder(Row.of(3, 33, 333, 3333));

        iterator.close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testAsyncLookupWithDynamicPartitionProjection(boolean primaryKey) throws Exception {
        sql(
                "CREATE TABLE ASYNC_DIM (i INT, j INT, dt STRING%s) "
                        + "PARTITIONED BY (`dt`) WITH ("
                        + "'lookup.cache' = 'memory', "
                        + "'continuous.discovery-interval' = '1 ms')",
                primaryKey ? ", PRIMARY KEY (dt, i, j) NOT ENFORCED" : "");
        sql(
                "INSERT INTO ASYNC_DIM VALUES "
                        + "(1, 11, '2026-08-25'), "
                        + "(1, 12, '2026-08-25'), "
                        + "(2, 21, '2026-08-25')");

        String query =
                "SELECT T.i, D.j FROM T LEFT JOIN ASYNC_DIM "
                        + "/*+ OPTIONS("
                        + "'scan.partitions' = 'max_pt()', "
                        + "'lookup.dynamic-partition.refresh-interval' = '1 ms', "
                        + "'lookup.async' = 'true') */ "
                        + "FOR SYSTEM_TIME AS OF T.proctime AS D ON T.i = D.i";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());

        sql("INSERT INTO T VALUES (1), (2)");
        assertThat(iterator.collect(3))
                .containsExactlyInAnyOrder(Row.of(1, 11), Row.of(1, 12), Row.of(2, 21));
        iterator.close();
    }

    @Test
    public void testLookupMaxPtDynamicBucketTable() throws Exception {
        sql(
                "CREATE TABLE PARTITIONED_DIM (pt STRING, k INT, v INT, PRIMARY KEY (k) NOT ENFORCED)"
                        + "PARTITIONED BY (`pt`) WITH ("
                        + "'bucket' = '-1', "
                        + "'lookup.dynamic-partition' = 'max_pt()', "
                        + "'lookup.dynamic-partition.refresh-interval' = '1 ms', "
                        + "'lookup.cache' = 'full', "
                        + "'continuous.discovery-interval'='1 ms')");
        String query =
                "SELECT T.i, D.v FROM T LEFT JOIN PARTITIONED_DIM for system_time as of T.proctime AS D ON T.i = D.k";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());

        sql("INSERT INTO PARTITIONED_DIM VALUES ('1', 1, 2)");
        Thread.sleep(2000); // wait refresh
        sql("INSERT INTO T VALUES (1)");
        List<Row> result = iterator.collect(1);
        assertThat(result).containsExactlyInAnyOrder(Row.of(1, 2));

        sql("INSERT INTO PARTITIONED_DIM VALUES ('2', 1, 3)");
        Thread.sleep(2000); // wait refresh
        sql("INSERT INTO T VALUES (1)");
        result = iterator.collect(1);
        assertThat(result).containsExactlyInAnyOrder(Row.of(1, 3));

        iterator.close();
    }

    @Test
    public void testAsyncRetryLookupSecKeyWithSequenceField() throws Exception {
        sql(
                "CREATE TABLE DIM_WITH_SEQUENCE (i INT PRIMARY KEY NOT ENFORCED, j INT, k1 INT, k2 INT) WITH"
                        + " ('continuous.discovery-interval'='1 ms', 'sequence.field' = 'j')");
        sql("INSERT INTO DIM_WITH_SEQUENCE VALUES (1, 1, 111, 1111), (2, 2, 111, 2222)");

        String query =
                "SELECT /*+ LOOKUP('table'='D', 'retry-predicate'='lookup_miss',"
                        + " 'retry-strategy'='fixed_delay', 'output-mode'='allow_unordered', 'fixed-delay'='500ms','max-attempts'='360') */"
                        + " T.i, D.i, D.j, D.k2 FROM T LEFT JOIN DIM_WITH_SEQUENCE /*+ OPTIONS('lookup.async'='true') */ for system_time as of T.proctime AS D ON T.i = D.k1";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());

        sql("INSERT INTO T VALUES (111)");
        sql("INSERT INTO T VALUES (333)");
        assertThat(iterator.collect(2))
                .containsExactlyInAnyOrder(Row.of(111, 1, 1, 1111), Row.of(111, 2, 2, 2222));

        sql("INSERT INTO DIM_WITH_SEQUENCE VALUES (2, 1, 111, 3333), (3, 3, 333, 3333)");
        sql("INSERT INTO T VALUES (111)");
        assertThat(iterator.collect(3))
                .containsExactlyInAnyOrder(
                        Row.of(111, 1, 1, 1111), Row.of(111, 2, 2, 2222), Row.of(333, 3, 3, 3333));

        iterator.close();
    }

    @Test
    public void testPartialCacheBucketKeyOrder() throws Exception {
        sql(
                "CREATE TABLE DIM (k2 INT, k1 INT, j INT , i INT, PRIMARY KEY(i, j) NOT ENFORCED) WITH"
                        + " ('continuous.discovery-interval'='1 ms', 'lookup.cache'='auto', 'bucket' = '2', 'bucket-key' = 'j')");

        sql("CREATE TABLE T2 (j INT, i INT, `proctime` AS PROCTIME())");

        sql("INSERT INTO DIM VALUES (1111, 111, 11, 1), (2222, 222, 22, 2)");

        String query =
                "SELECT T2.i, D.j, D.k1, D.k2 FROM T2 LEFT JOIN DIM for system_time as of T2.proctime AS D ON T2.i = D.i and T2.j = D.j";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());

        sql("INSERT INTO T2 VALUES (11, 1), (22, 2), (33, 3)");
        List<Row> result = iterator.collect(3);
        assertThat(result)
                .containsExactlyInAnyOrder(
                        Row.of(1, 11, 111, 1111),
                        Row.of(2, 22, 222, 2222),
                        Row.of(3, null, null, null));

        sql("INSERT INTO DIM VALUES (2222, 222, 11, 1), (3333, 333, 33, 3)");
        Thread.sleep(2000); // wait refresh
        sql("INSERT INTO T2 VALUES (11, 1), (22, 2), (33, 3), (44, 4)");
        result = iterator.collect(4);
        assertThat(result)
                .containsExactlyInAnyOrder(
                        Row.of(1, 11, 222, 2222),
                        Row.of(2, 22, 222, 2222),
                        Row.of(3, 33, 333, 3333),
                        Row.of(4, null, null, null));

        iterator.close();
    }

    @Test
    public void testOverwriteNonPkDimTable() throws Exception {
        sql(
                "CREATE TABLE DIM (i INT, v int, pt STRING) "
                        + "PARTITIONED BY (pt) WITH ('continuous.discovery-interval'='1 ms')");

        BlockingIterator<Row, Row> iterator =
                streamSqlBlockIter(
                        "SELECT T.i, D.v, D.pt FROM T LEFT JOIN DIM FOR SYSTEM_TIME AS OF T.proctime AS D ON T.i = D.i");

        sql("INSERT INTO DIM VALUES (1, 11, 'A'), (2, 22, 'B')");
        sql("INSERT INTO T VALUES (1), (2)");

        List<Row> result = iterator.collect(2);
        assertThat(result).containsExactlyInAnyOrder(Row.of(1, 11, "A"), Row.of(2, 22, "B"));

        sql("INSERT OVERWRITE DIM PARTITION (pt='B') VALUES (3, 33)");
        Thread.sleep(2000); // wait refresh
        sql("INSERT INTO T VALUES (3)");

        result = iterator.collect(1);
        assertThat(result).containsExactlyInAnyOrder(Row.of(3, 33, "B"));

        iterator.close();
    }

    @Test
    public void testLookupMultiPartitionLevelMaxPt() throws Exception {
        sql(
                "CREATE TABLE PARTITIONED_DIM (pt1 STRING, pt2 INT, pt3 INT, i INT, v INT)"
                        + "PARTITIONED BY (`pt1`, `pt2`, `pt3`) WITH ("
                        + "'scan.partitions' = 'pt1=max_pt(),pt2=max_pt()', "
                        + "'lookup.dynamic-partition.refresh-interval' = '1 ms', "
                        + "'lookup.cache' = 'full', "
                        + "'continuous.discovery-interval'='1 ms')");

        String query =
                "SELECT D.pt1, D.pt2, D.pt3, T.i, D.v FROM T LEFT JOIN PARTITIONED_DIM for SYSTEM_TIME AS OF T.proctime AS D ON T.i = D.i";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());

        sql(
                "INSERT INTO PARTITIONED_DIM VALUES ('202415', 15, 1, 1, 1), ('202415', 15, 2, 1, 1), ('202414', 15, 1, 1, 1)");
        Thread.sleep(500); // wait refresh
        sql("INSERT INTO T VALUES (1)");
        List<Row> result = iterator.collect(2);
        assertThat(result)
                .containsExactlyInAnyOrder(
                        Row.of("202415", 15, 1, 1, 1), Row.of("202415", 15, 2, 1, 1));

        sql("INSERT INTO PARTITIONED_DIM VALUES ('202416', 15, 1, 2, 2), ('202416', 15, 2, 2, 2)");
        Thread.sleep(500); // wait refresh
        sql("INSERT INTO T VALUES (2)");
        result = iterator.collect(2);
        assertThat(result)
                .containsExactlyInAnyOrder(
                        Row.of("202416", 15, 1, 2, 2), Row.of("202416", 15, 2, 2, 2));

        sql("ALTER TABLE PARTITIONED_DIM DROP PARTITION (pt1 = '202416',pt2 = '15',pt3 = '1')");
        Thread.sleep(500); // wait refresh
        sql("INSERT INTO T VALUES (1), (2)");
        result = iterator.collect(2);
        assertThat(result)
                .containsExactlyInAnyOrder(
                        Row.of(null, null, null, 1, null), Row.of("202416", 15, 2, 2, 2));

        iterator.close();
    }

    @Test
    public void testLookupSpecifiedPartition() throws Exception {
        sql(
                "CREATE TABLE PARTITIONED_DIM (pt STRING, k INT, v INT, PRIMARY KEY (pt, k) NOT ENFORCED) "
                        + "PARTITIONED BY (pt) WITH ( "
                        + "'bucket' = '1', "
                        + "'lookup.cache' = 'full', "
                        + "'continuous.discovery-interval'='1 ms')");

        sql("INSERT INTO T VALUES (1), (2)");
        sql(
                "INSERT INTO PARTITIONED_DIM VALUES "
                        + "('a', 1, 10), ('a', 2, 20), ('b', 1, 11), ('b', 3, 31), ('c', 1, 12), ('c', 2, 22), ('c', 3, 32)");

        String query =
                "SELECT T.i, D.v FROM T "
                        + "LEFT JOIN PARTITIONED_DIM /*+ OPTIONS('scan.partitions' = 'pt=b;pt=c') */ "
                        + "for system_time as of T.proctime AS D ON T.i = D.k";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());
        List<Row> result = iterator.collect(3);
        assertThat(result).containsExactlyInAnyOrder(Row.of(1, 11), Row.of(1, 12), Row.of(2, 22));
        iterator.close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testMaxPtAndOverwrite(boolean refreshPartitionQuickly) throws Exception {
        sql(
                "CREATE TABLE PARTITIONED_DIM (pt INT, k INT, v INT) "
                        + "PARTITIONED BY (`pt`) WITH ("
                        + "'bucket' = '2', "
                        + "'bucket-key' = 'k', "
                        + "'lookup.dynamic-partition' = 'max_pt()', "
                        + "'lookup.dynamic-partition.refresh-interval' = '%s', "
                        + "'continuous.discovery-interval'='1 ms')",
                refreshPartitionQuickly ? "10 ms" : "99999 s");
        sql(
                "INSERT INTO PARTITIONED_DIM VALUES (1, 1, 101), (1, 2, 102), (2, 1, 201), (2, 2, 202)");

        sql("INSERT INTO T VALUES (1), (2), (3)");
        String query =
                "SELECT T.i, D.v FROM T "
                        + "LEFT JOIN PARTITIONED_DIM /*+ OPTIONS('scan.partitions' = 'max_pt()') */ "
                        + "for system_time as of T.proctime AS D ON T.i = D.k";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());
        List<Row> result = iterator.collect(3);
        assertThat(result)
                .containsExactlyInAnyOrder(Row.of(1, 201), Row.of(2, 202), Row.of(3, null));

        sql(
                "INSERT OVERWRITE PARTITIONED_DIM PARTITION (pt = 2) VALUES (1, 211), (2, 212), (3, 213)");
        sql("INSERT INTO T VALUES (1), (2), (3)");
        result = iterator.collect(3);
        assertThat(result)
                .containsExactlyInAnyOrder(Row.of(1, 211), Row.of(2, 212), Row.of(3, 213));

        // overwrite old partition
        sql(
                "INSERT OVERWRITE PARTITIONED_DIM PARTITION (pt = 1) VALUES (1, 111), (2, 112), (3, 113)");
        sql("INSERT INTO T VALUES (1), (2), (3)");
        result = iterator.collect(3);
        assertThat(result)
                .containsExactlyInAnyOrder(Row.of(1, 211), Row.of(2, 212), Row.of(3, 213));

        // overwrite new MAX partition
        sql(
                "INSERT OVERWRITE PARTITIONED_DIM PARTITION (pt = 3) VALUES (1, 301), (2, 302), (3, 303)");
        sql("INSERT INTO T VALUES (1), (2), (3)");
        result = iterator.collect(3);
        if (refreshPartitionQuickly) {
            assertThat(result)
                    .containsExactlyInAnyOrder(Row.of(1, 301), Row.of(2, 302), Row.of(3, 303));
        } else {
            // MAX_PT isn't changed
            assertThat(result)
                    .containsExactlyInAnyOrder(Row.of(1, 211), Row.of(2, 212), Row.of(3, 213));
        }
    }

    @Test
    public void testAsyncPartitionRefresh() throws Exception {
        // This test verifies asynchronous partition refresh:
        // when max_pt() changes, the lookup table is refreshed in a background thread,
        // old partition data continues serving queries until the new partition is fully loaded.
        sql(
                "CREATE TABLE PARTITIONED_DIM (pt STRING, k INT, v INT, PRIMARY KEY (pt, k) NOT ENFORCED)"
                        + "PARTITIONED BY (`pt`) WITH ("
                        + "'bucket' = '1', "
                        + "'lookup.dynamic-partition' = 'max_pt()', "
                        + "'lookup.dynamic-partition.refresh-interval' = '1 ms', "
                        + "'lookup.dynamic-partition.refresh.async' = 'true', "
                        + "'lookup.cache' = 'full', "
                        + "'continuous.discovery-interval'='1 ms')");

        // insert data into partition '1'
        sql("INSERT INTO PARTITIONED_DIM VALUES ('1', 1, 100), ('1', 2, 200)");

        String query =
                "SELECT T.i, D.v FROM T LEFT JOIN PARTITIONED_DIM "
                        + "for system_time as of T.proctime AS D ON T.i = D.k";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());

        // verify initial lookup returns partition '1' data
        sql("INSERT INTO T VALUES (1), (2)");
        List<Row> result = iterator.collect(2);
        assertThat(result).containsExactlyInAnyOrder(Row.of(1, 100), Row.of(2, 200));

        // The triggering lookup keeps serving the old partition until the background load swaps.
        sql("INSERT INTO PARTITIONED_DIM VALUES ('2', 1, 1000), ('2', 2, 2000)");
        sql("INSERT INTO T VALUES (1), (2)");
        result = iterator.collect(2);
        assertThat(result).containsExactlyInAnyOrder(Row.of(1, 100), Row.of(2, 200));

        Thread.sleep(500);
        sql("INSERT INTO T VALUES (1), (2)");
        result = iterator.collect(2);
        assertThat(result).containsExactlyInAnyOrder(Row.of(1, 1000), Row.of(2, 2000));

        // Repeat the transition to verify more than one asynchronous swap.
        sql("INSERT INTO PARTITIONED_DIM VALUES ('3', 1, 10000), ('3', 2, 20000)");
        sql("INSERT INTO T VALUES (1), (2)");
        result = iterator.collect(2);
        assertThat(result).containsExactlyInAnyOrder(Row.of(1, 1000), Row.of(2, 2000));

        Thread.sleep(500);
        sql("INSERT INTO T VALUES (1), (2)");
        result = iterator.collect(2);
        assertThat(result).containsExactlyInAnyOrder(Row.of(1, 10000), Row.of(2, 20000));

        iterator.close();
    }

    @Test
    public void testAsyncPartitionRefreshWithMultiPartitionKeys() throws Exception {
        // Verify async partition refresh works correctly with multi-level partition keys.
        sql(
                "CREATE TABLE PARTITIONED_DIM (pt1 STRING, pt2 INT, k INT, v INT, PRIMARY KEY (pt1, pt2, k) NOT ENFORCED)"
                        + "PARTITIONED BY (`pt1`, `pt2`) WITH ("
                        + "'bucket' = '1', "
                        + "'scan.partitions' = 'pt1=max_pt()', "
                        + "'lookup.dynamic-partition.refresh-interval' = '1 ms', "
                        + "'lookup.dynamic-partition.refresh.async' = 'true', "
                        + "'lookup.cache' = 'full', "
                        + "'continuous.discovery-interval'='1 ms')");

        sql(
                "INSERT INTO PARTITIONED_DIM VALUES "
                        + "('2024', 1, 1, 100), ('2024', 1, 2, 200), "
                        + "('2024', 2, 1, 300), ('2024', 2, 2, 400)");

        String query =
                "SELECT D.pt1, D.pt2, T.i, D.v FROM T LEFT JOIN PARTITIONED_DIM "
                        + "for system_time as of T.proctime AS D ON T.i = D.k";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());

        sql("INSERT INTO T VALUES (1), (2)");
        List<Row> result = iterator.collect(4);
        assertThat(result)
                .containsExactlyInAnyOrder(
                        Row.of("2024", 1, 1, 100),
                        Row.of("2024", 1, 2, 200),
                        Row.of("2024", 2, 1, 300),
                        Row.of("2024", 2, 2, 400));

        // insert new max partition '2025' with sub-partitions
        sql(
                "INSERT INTO PARTITIONED_DIM VALUES "
                        + "('2025', 1, 1, 1000), ('2025', 1, 2, 2000), "
                        + "('2025', 2, 1, 3000), ('2025', 2, 2, 4000)");
        sql("INSERT INTO T VALUES (1), (2)");
        result = iterator.collect(4);
        assertThat(result)
                .containsExactlyInAnyOrder(
                        Row.of("2024", 1, 1, 100),
                        Row.of("2024", 1, 2, 200),
                        Row.of("2024", 2, 1, 300),
                        Row.of("2024", 2, 2, 400));

        Thread.sleep(500);
        sql("INSERT INTO T VALUES (1), (2)");
        result = iterator.collect(4);
        assertThat(result)
                .containsExactlyInAnyOrder(
                        Row.of("2025", 1, 1, 1000),
                        Row.of("2025", 1, 2, 2000),
                        Row.of("2025", 2, 1, 3000),
                        Row.of("2025", 2, 2, 4000));

        iterator.close();
    }

    @Test
    public void testAsyncPartitionRefreshWithNonPkTable() throws Exception {
        // Verify async partition refresh works correctly with non-primary-key append tables.
        sql(
                "CREATE TABLE NON_PK_DIM (pt STRING, k INT, v INT)"
                        + "PARTITIONED BY (`pt`) WITH ("
                        + "'lookup.dynamic-partition' = 'max_pt()', "
                        + "'lookup.dynamic-partition.refresh-interval' = '1 ms', "
                        + "'lookup.dynamic-partition.refresh.async' = 'true', "
                        + "'lookup.cache' = 'full', "
                        + "'continuous.discovery-interval'='1 ms')");

        sql("INSERT INTO NON_PK_DIM VALUES ('1', 1, 100), ('1', 1, 101), ('1', 2, 200)");

        String query =
                "SELECT T.i, D.v FROM T LEFT JOIN NON_PK_DIM "
                        + "for system_time as of T.proctime AS D ON T.i = D.k";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());

        sql("INSERT INTO T VALUES (1), (2)");
        List<Row> result = iterator.collect(3);
        // non-pk table may return multiple matches
        assertThat(result)
                .containsExactlyInAnyOrder(Row.of(1, 100), Row.of(1, 101), Row.of(2, 200));

        // insert new partition '2' to trigger async refresh
        sql("INSERT INTO NON_PK_DIM VALUES ('2', 1, 1000), ('2', 1, 1001), ('2', 2, 2000)");
        sql("INSERT INTO T VALUES (1), (2)");
        iterator.collect(3);
        Thread.sleep(500);
        sql("INSERT INTO T VALUES (1), (2)");
        result = iterator.collect(3);
        assertThat(result)
                .containsExactlyInAnyOrder(Row.of(1, 1000), Row.of(1, 1001), Row.of(2, 2000));

        iterator.close();
    }

    @Test
    public void testLookupBlobAsDescriptorOnNormalBlobTable() throws Exception {
        // Test that lookup.blob-as-descriptor works correctly even when the table was NOT
        // written with blob-as-descriptor=true. Previously this would fail with
        // "Blob data can not convert to descriptor" because BlobFormatReader returned BlobData
        // which cannot be converted to a descriptor. Blob tables cannot define primary keys
        // (row-tracking requirement), so use an append-only table with id as the lookup key.
        sql(
                "CREATE TABLE BLOB_DIM (id INT, name STRING, picture BYTES) WITH ("
                        + "'row-tracking.enabled'='true', "
                        + "'data-evolution.enabled'='true', "
                        + "'blob-field'='picture', "
                        + "'lookup.blob-as-descriptor'='true', "
                        + "'lookup.cache'='full', "
                        + "'continuous.discovery-interval'='1 ms')");

        // Write raw blob data (NOT as descriptor) — this is the normal write path.
        sql("INSERT INTO BLOB_DIM VALUES (1, 'cat', X'48656C6C6F'), (2, 'dog', X'576F726C64')");

        // Lookup join with lookup.blob-as-descriptor=true.
        // The fix forces the reader to use blob-as-descriptor mode so that BlobFormatReader
        // returns BlobRef (which supports toDescriptor()) instead of BlobData.
        String query =
                "SELECT T.i, D.name, D.picture FROM T LEFT JOIN BLOB_DIM "
                        + "for system_time as of T.proctime AS D ON T.i = D.id";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());

        sql("INSERT INTO T VALUES (1), (2), (3)");
        List<Row> result = iterator.collect(3);

        // With lookup.blob-as-descriptor=true, the BLOB fields should be returned as
        // serialized BlobDescriptor bytes (not the original raw data).
        assertThat(result).hasSize(3);

        // Verify non-blob fields are correct
        assertThat(result.stream().map(r -> r.getField(1)))
                .containsExactlyInAnyOrder("cat", "dog", null);

        // For matched rows, the picture field should contain valid BlobDescriptor bytes
        for (Row row : result) {
            if (row.getField(1) != null) {
                byte[] descriptorBytes = (byte[]) row.getField(2);
                assertThat(descriptorBytes).isNotNull();
                // Verify it's a valid BlobDescriptor by deserializing
                BlobDescriptor descriptor = BlobDescriptor.deserialize(descriptorBytes);
                assertThat(descriptor.uri()).isNotEmpty();
                assertThat(descriptor.length()).isGreaterThan(0);
            }
        }

        iterator.close();
    }

    @Test
    public void testLookupArrayBlobAsDescriptorOnNormalBlobTable() throws Exception {
        sql(
                "CREATE TABLE ARRAY_BLOB_DIM (id INT, name STRING, pictures ARRAY<BYTES>) WITH ("
                        + "'row-tracking.enabled'='true', "
                        + "'data-evolution.enabled'='true', "
                        + "'blob-field'='pictures', "
                        + "'lookup.blob-as-descriptor'='true', "
                        + "'lookup.cache'='full', "
                        + "'continuous.discovery-interval'='1 ms')");

        String dataId =
                TestValuesTableFactory.registerData(
                        Arrays.asList(
                                Row.of(
                                        1,
                                        "cat",
                                        new byte[][] {
                                            new byte[] {72, 101, 108, 108, 111},
                                            new byte[] {89, 69}
                                        }),
                                Row.of(
                                        2,
                                        "dog",
                                        new byte[][] {new byte[] {87, 111, 114, 108, 100}})));
        sql(
                "CREATE TEMPORARY TABLE ARRAY_BLOB_SOURCE "
                        + "(id INT, name STRING, pictures ARRAY<BYTES>) WITH ("
                        + "'connector'='values', 'bounded'='true', 'data-id'='%s')",
                dataId);
        sql("INSERT INTO ARRAY_BLOB_DIM SELECT * FROM ARRAY_BLOB_SOURCE");

        String query =
                "SELECT T.i, D.name, D.pictures[1], D.pictures[2] FROM T "
                        + "LEFT JOIN ARRAY_BLOB_DIM for system_time as of T.proctime AS D "
                        + "ON T.i = D.id";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());

        sql("INSERT INTO T VALUES (1), (2), (3)");
        List<Row> result = iterator.collect(3);
        assertThat(result).hasSize(3);

        Row first = result.stream().filter(row -> row.getField(0).equals(1)).findFirst().get();
        assertThat(first.getField(1)).isEqualTo("cat");
        assertThat(BlobDescriptor.deserialize((byte[]) first.getField(2)).length()).isEqualTo(5);
        assertThat(BlobDescriptor.deserialize((byte[]) first.getField(3)).length()).isEqualTo(2);

        Row second = result.stream().filter(row -> row.getField(0).equals(2)).findFirst().get();
        assertThat(second.getField(1)).isEqualTo("dog");
        assertThat(BlobDescriptor.deserialize((byte[]) second.getField(2)).length()).isEqualTo(5);
        assertThat(second.getField(3)).isNull();

        Row missing = result.stream().filter(row -> row.getField(0).equals(3)).findFirst().get();
        assertThat(missing.getField(1)).isNull();
        assertThat(missing.getField(2)).isNull();
        assertThat(missing.getField(3)).isNull();

        iterator.close();
    }

    @Test
    public void testLookupMapBlobAsDescriptorOnNormalBlobTable() throws Exception {
        sql(
                "CREATE TABLE MAP_BLOB_DIM (id INT, name STRING, pictures MAP<INT, BYTES>) WITH ("
                        + "'row-tracking.enabled'='true', "
                        + "'data-evolution.enabled'='true', "
                        + "'blob-field'='pictures', "
                        + "'lookup.blob-as-descriptor'='true', "
                        + "'lookup.cache'='full', "
                        + "'continuous.discovery-interval'='1 ms')");

        Map<Integer, byte[]> firstPictures = new LinkedHashMap<>();
        firstPictures.put(1, new byte[] {72, 101, 108, 108, 111});
        firstPictures.put(2, new byte[] {89, 69});
        Map<Integer, byte[]> secondPictures = new LinkedHashMap<>();
        secondPictures.put(1, new byte[] {87, 111, 114, 108, 100});
        String dataId =
                TestValuesTableFactory.registerData(
                        Arrays.asList(
                                Row.of(1, "cat", firstPictures), Row.of(2, "dog", secondPictures)));
        sql(
                "CREATE TEMPORARY TABLE MAP_BLOB_SOURCE "
                        + "(id INT, name STRING, pictures MAP<INT, BYTES>) WITH ("
                        + "'connector'='values', 'bounded'='true', 'data-id'='%s')",
                dataId);
        sql("INSERT INTO MAP_BLOB_DIM SELECT * FROM MAP_BLOB_SOURCE");

        String query =
                "SELECT T.i, D.name, D.pictures[1], D.pictures[2] FROM T "
                        + "LEFT JOIN MAP_BLOB_DIM for system_time as of T.proctime AS D "
                        + "ON T.i = D.id";
        BlockingIterator<Row, Row> iterator = BlockingIterator.of(sEnv.executeSql(query).collect());

        sql("INSERT INTO T VALUES (1), (2), (3)");
        List<Row> result = iterator.collect(3);
        assertThat(result).hasSize(3);

        Row first = result.stream().filter(row -> row.getField(0).equals(1)).findFirst().get();
        assertThat(first.getField(1)).isEqualTo("cat");
        assertThat(BlobDescriptor.deserialize((byte[]) first.getField(2)).length()).isEqualTo(5);
        assertThat(BlobDescriptor.deserialize((byte[]) first.getField(3)).length()).isEqualTo(2);

        Row second = result.stream().filter(row -> row.getField(0).equals(2)).findFirst().get();
        assertThat(second.getField(1)).isEqualTo("dog");
        assertThat(BlobDescriptor.deserialize((byte[]) second.getField(2)).length()).isEqualTo(5);
        assertThat(second.getField(3)).isNull();

        Row missing = result.stream().filter(row -> row.getField(0).equals(3)).findFirst().get();
        assertThat(missing.getField(1)).isNull();
        assertThat(missing.getField(2)).isNull();
        assertThat(missing.getField(3)).isNull();

        iterator.close();
    }
}
