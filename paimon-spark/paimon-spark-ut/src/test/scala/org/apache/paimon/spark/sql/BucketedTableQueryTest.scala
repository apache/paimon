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

package org.apache.paimon.spark.sql

import org.apache.paimon.catalog.Identifier
import org.apache.paimon.data.{BinaryString, GenericRow}
import org.apache.paimon.schema.Schema
import org.apache.paimon.spark.{PaimonBucketedInputPartition, PaimonScan, PaimonSparkTestBase}
import org.apache.paimon.spark.commands.BucketExpression.quote
import org.apache.paimon.table.source.DataSplit
import org.apache.paimon.types.DataTypes

import org.apache.spark.sql.Row
import org.apache.spark.sql.connector.expressions.SortDirection
import org.apache.spark.sql.execution.SortExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.exchange.ShuffleExchangeLike

class BucketedTableQueryTest extends PaimonSparkTestBase with AdaptiveSparkPlanHelper {
  private def checkAnswerAndShuffleSorts(query: String, numShuffles: Int, numSorts: Int): Unit = {
    var expectedResult: Array[Row] = null
    // avoid config default value change in future, so specify it manually
    withSparkSQLConf(
      "spark.sql.sources.v2.bucketing.enabled" -> "false",
      "spark.sql.autoBroadcastJoinThreshold" -> "-1") {
      expectedResult = spark.sql(query).collect()
    }
    withSparkSQLConf(
      "spark.sql.sources.v2.bucketing.enabled" -> "true",
      "spark.paimon.scan.preserve-data-grouping" -> "true",
      "spark.sql.requireAllClusterKeysForCoPartition" -> "false",
      "spark.sql.autoBroadcastJoinThreshold" -> "-1"
    ) {
      val df = spark.sql(query)
      checkAnswer(df, expectedResult.toSeq)
      assert(collect(df.queryExecution.executedPlan) {
        case shuffle: ShuffleExchangeLike => shuffle
      }.size == numShuffles)
      if (gteqSpark3_4) {
        assert(collect(df.queryExecution.executedPlan) {
          case sort: SortExec => sort
        }.size == numSorts)
      }
    }
  }

  test("wide decimal primary keys do not advertise string ordering") {
    assume(gteqSpark3_4)
    withTable("k", "v") {
      val options = "TBLPROPERTIES ('primary-key'='id,a','bucket'='2','bucket-key'='id')"
      sql(s"CREATE TABLE k (id INT, a STRING COMMENT '__DECIMAL_FIELD;40,2') $options")
      sql(s"CREATE TABLE v (id INT, a STRING) $options")
      sql("INSERT INTO k SELECT /*+ COALESCE(1) */ * FROM VALUES (1,'2'),(1,'10') AS t(id,a)")
      sql("INSERT INTO v SELECT /*+ COALESCE(1) */ * FROM VALUES (1,'2.00'),(1,'10.00') AS t(id,a)")
      withSparkSQLConf(
        "spark.sql.sources.v2.bucketing.enabled" -> "true",
        "spark.paimon.scan.preserve-data-grouping" -> "true",
        "spark.sql.requireAllClusterKeysForCoPartition" -> "false",
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.autoBroadcastJoinThreshold" -> "-1"
      ) {
        checkAnswer(sql("SELECT * FROM k JOIN v USING(id,a)"), Seq(Row(1, "2.00"), Row(1, "10.00")))
        checkAnswer(
          sql("SELECT a,row_number() OVER (PARTITION BY id ORDER BY a) FROM k"),
          Seq(Row("10.00", 1), Row("2.00", 2)))
      }
    }
  }

  test("Query on a rescaled bucket table") {
    assume(gteqSpark3_3)

    withTable("t1", "t2") {

      spark.sql(
        "CREATE TABLE t1 (id INT, c STRING, dt STRING) partitioned by (dt) TBLPROPERTIES ('bucket'='2', 'bucket-key' = 'id')")
      spark.sql(
        "CREATE TABLE t2 (id INT, c STRING, dt STRING) partitioned by (dt) TBLPROPERTIES ('bucket'='3', 'bucket-key' = 'id')")
      spark.sql("INSERT INTO t1 VALUES (1, 'x1', '20250101'), (3, 'x2', '20250101')")
      spark.sql("INSERT INTO t2 VALUES (1, 'x1', '20250101'), (4, 'x2', '20250101')")
      checkAnswerAndShuffleSorts(
        "SELECT * FROM t1 JOIN t2 on t1.id = t2.id and t1.dt = '20250101' and t2.dt = '20250101'",
        2,
        2)
      spark.sql("ALTER TABLE t1 SET TBLPROPERTIES ('bucket' = '3')")
      checkAnswerAndShuffleSorts(
        "SELECT * FROM t1 JOIN t2 on t1.id = t2.id and t1.dt = t2.dt ",
        2,
        2)
    }

    withTable("t1", "t2") {

      spark.sql(
        "CREATE TABLE t1 (id INT, c STRING, dt STRING) partitioned by (dt) TBLPROPERTIES ('bucket'='2', 'bucket-key' = 'id')")
      spark.sql(
        "CREATE TABLE t2 (id INT, c STRING, dt STRING) partitioned by (dt) TBLPROPERTIES ('bucket'='2', 'bucket-key' = 'id')")
      // TODO if the input partition is not aligned by bucket value, the bucket join will not be applied.
      spark.sql("INSERT INTO t1 VALUES (1, 'x1', '20250101'), (2, 'x2', '20250101')")
      spark.sql("INSERT INTO t2 VALUES (1, 'x1', '20250101'), (5, 'x2', '20250101')")
      checkAnswerAndShuffleSorts(
        "SELECT * FROM t1 JOIN t2 on t1.id = t2.id and t1.dt = '20250101' and t2.dt = '20250101'",
        0,
        2)
      spark.sql("ALTER TABLE t1 SET TBLPROPERTIES ('bucket' = '3')")
      checkAnswerAndShuffleSorts(
        "SELECT * FROM t1 JOIN t2 on t1.id = t2.id and t1.dt = t2.dt ",
        0,
        2)
    }
  }

  test("Query on a bucketed table - join - positive case") {
    assume(gteqSpark3_3)

    withTable("t1", "t2", "t3", "t4", "t5", "t6") {
      spark.sql(
        "CREATE TABLE t1 (id INT, c STRING) TBLPROPERTIES ('primary-key' = 'id', 'bucket'='10')")
      spark.sql("INSERT INTO t1 VALUES (1, 'x1'), (2, 'x3'), (3, 'x3'), (4, 'x4'), (5, 'x5')")

      // all matched
      spark.sql(
        "CREATE TABLE t2 (id INT, c STRING) TBLPROPERTIES ('primary-key' = 'id', 'bucket'='10')")
      spark.sql("INSERT INTO t2 VALUES (1, 'x1'), (2, 'x3'), (3, 'x3'), (4, 'x4'), (5, 'x5')")
      checkAnswerAndShuffleSorts("SELECT * FROM t1 JOIN t2 on t1.id = t2.id", 0, 0)

      // different primary-key name but does not matter
      spark.sql(
        "CREATE TABLE t3 (id2 INT, c STRING) TBLPROPERTIES ('primary-key' = 'id2', 'bucket'='10')")
      spark.sql("INSERT INTO t3 VALUES (1, 'x1'), (2, 'x3'), (3, 'x3'), (4, 'x4'), (5, 'x5')")
      checkAnswerAndShuffleSorts("SELECT * FROM t1 JOIN t3 on t1.id = t3.id2", 0, 0)

      // one primary-key table and one bucketed table
      spark.sql(
        "CREATE TABLE t4 (id INT, c STRING) TBLPROPERTIES ('bucket-key' = 'id', 'bucket'='10')")
      spark.sql("INSERT INTO t4 VALUES (1, 'x1'), (2, 'x3'), (3, 'x3'), (4, 'x4'), (5, 'x5')")
      checkAnswerAndShuffleSorts("SELECT * FROM t1 JOIN t4 on t1.id = t4.id", 0, 1)

      // one primary-key table and
      // one primary-key table with two primary keys and one bucket column
      spark.sql(
        "CREATE TABLE t5 (id INT, c STRING) TBLPROPERTIES ('primary-key' = 'id,c', 'bucket-key' = 'id', 'bucket'='10')")
      spark.sql("INSERT INTO t5 VALUES (1, 'x1'), (2, 'x3'), (3, 'x3'), (4, 'x4'), (5, 'x5')")
      checkAnswerAndShuffleSorts("SELECT * FROM t1 JOIN t5 on t1.id = t5.id", 0, 0)

      // one primary-key table and
      // one primary-key table with two primary keys and one primary key is the partition column
      spark.sql(
        "CREATE TABLE t6 (id INT, data STRING, year STRING) PARTITIONED BY (year) TBLPROPERTIES ('primary-key' = 'id,year', 'bucket'='10')")
      spark.sql(
        "INSERT INTO t6 VALUES (1, 'x1', '2020'), (2, 'x3', '2020'), (3, 'x3', '2021'), (4, 'x4', '2021'), (5, 'x5', '2021')")
      checkAnswerAndShuffleSorts("SELECT * FROM t1 JOIN t6 on t1.id = t6.id", 0, 0)
    }
  }

  test("Query on a bucketed table - join - negative case") {
    assume(gteqSpark3_3)

    withTable("t1", "t2", "t3", "t4", "t5", "t6", "t7") {
      spark.sql(
        "CREATE TABLE t1 (id INT, c STRING) TBLPROPERTIES ('primary-key' = 'id', 'bucket'='10')")
      spark.sql("INSERT INTO t1 VALUES (1, 'x1'), (2, 'x3'), (3, 'x3'), (4, 'x4'), (5, 'x5')")

      // dynamic bucket number
      spark.sql("CREATE TABLE t2 (id INT, c STRING) TBLPROPERTIES ('primary-key' = 'id')")
      spark.sql("INSERT INTO t2 VALUES (1, 'x1'), (2, 'x3'), (3, 'x3'), (4, 'x4'), (5, 'x5')")
      checkAnswerAndShuffleSorts("SELECT * FROM t1 JOIN t2 on t1.id = t2.id", 2, 2)

      // different bucket number
      spark.sql(
        "CREATE TABLE t3 (id INT, c STRING) TBLPROPERTIES ('primary-key' = 'id', 'bucket'='2')")
      spark.sql("INSERT INTO t3 VALUES (1, 'x1'), (2, 'x3'), (3, 'x3'), (4, 'x4'), (5, 'x5')")
      checkAnswerAndShuffleSorts("SELECT * FROM t1 JOIN t3 on t1.id = t3.id", 2, 2)

      // different primary-key data type
      spark.sql(
        "CREATE TABLE t4 (id STRING, c STRING) TBLPROPERTIES ('primary-key' = 'id', 'bucket'='10')")
      spark.sql("INSERT INTO t4 VALUES (1, 'x1'), (2, 'x3'), (3, 'x3'), (4, 'x4'), (5, 'x5')")
      checkAnswerAndShuffleSorts("SELECT * FROM t1 JOIN t4 on t1.id = t4.id", 2, 2)

      // different input partition number
      spark.sql(
        "CREATE TABLE t5 (id INT, c STRING) TBLPROPERTIES ('primary-key' = 'id', 'bucket'='10')")
      spark.sql("INSERT INTO t5 VALUES (1, 'x1')")
      if (gteqSpark4_0) {
        checkAnswerAndShuffleSorts("SELECT * FROM t1 JOIN t5 on t1.id = t5.id", 0, 0)
      } else {
        checkAnswerAndShuffleSorts("SELECT * FROM t1 JOIN t5 on t1.id = t5.id", 2, 2)
      }

      // one more bucket keys
      spark.sql(
        "CREATE TABLE t6 (id1 INT, id2 INT, c STRING) TBLPROPERTIES ('bucket-key' = 'id1,id2', 'bucket'='10')")
      spark.sql(
        "INSERT INTO t6 VALUES (1, 1, 'x1'), (2, 2, 'x3'), (3, 3, 'x3'), (4, 4, 'x4'), (5, 5, 'x5')")
      checkAnswerAndShuffleSorts("SELECT * FROM t1 JOIN t6 on t1.id = t6.id1", 2, 2)

      // primary-key table with three primary keys and one primary key is the partition column
      spark.sql(
        "CREATE TABLE t7 (id1 INT, id2 STRING, year STRING) PARTITIONED BY (year) TBLPROPERTIES ('primary-key' = 'id1,id2,year', 'bucket'='10')")
      spark.sql(
        "INSERT INTO t7 VALUES (1, 'x1', '2020'), (2, 'x3', '2020'), (3, 'x3', '2021'), (4, 'x4', '2021'), (5, 'x5', '2021')")
      checkAnswerAndShuffleSorts("SELECT * FROM t1 JOIN t7 on t1.id = t7.id1", 2, 2)
    }
  }

  test("Query on a bucketed table - join - bucket key of an unsupported timestamp precision") {
    assume(gteqSpark3_3)

    // Spark cannot express a parameterized timestamp in DDL, so go through the table API. Spark's
    // timestamp precision is fixed to 6, hence a bucket key of another precision is not
    // distinguishable in the reported transform while Paimon buckets it differently.
    Seq(("ts3", DataTypes.TIMESTAMP_MILLIS()), ("ts6", DataTypes.TIMESTAMP())).foreach {
      case (name, tsType) =>
        paimonCatalog.createTable(
          Identifier.create(dbName0, name),
          Schema.newBuilder
            .column("ts", tsType)
            .column("c", DataTypes.STRING())
            .option("bucket-key", "ts")
            .option("bucket", "2")
            .build,
          false
        )
        spark.sql(s"""
                     |INSERT INTO $name VALUES
                     |(timestamp'2024-01-01 00:00:01', 'x1'), (timestamp'2024-01-01 00:00:02', 'x2'),
                     |(timestamp'2024-01-01 00:00:03', 'x3'), (timestamp'2024-01-01 00:00:04', 'x4'),
                     |(timestamp'2024-01-01 00:00:05', 'x5'), (timestamp'2024-01-01 00:00:06', 'x6'),
                     |(timestamp'2024-01-01 00:00:07', 'x7'), (timestamp'2024-01-01 00:00:08', 'x8')
                     |""".stripMargin)
    }

    try {
      checkAnswerAndShuffleSorts("SELECT * FROM ts3 JOIN ts6 on ts3.ts = ts6.ts", 2, 2)
    } finally {
      spark.sql("DROP TABLE IF EXISTS ts3")
      spark.sql("DROP TABLE IF EXISTS ts6")
    }
  }

  test("Query on a bucketed table - other operators") {
    assume(gteqSpark3_3)

    withTable("t1") {
      spark.sql(
        "CREATE TABLE t1 (id INT, c STRING) TBLPROPERTIES ('primary-key' = 'id', 'bucket'='10')")
      spark.sql("INSERT INTO t1 VALUES (1, 'x1'), (2, 'x3'), (3, 'x3'), (4, 'x4'), (5, 'x5')")

      checkAnswerAndShuffleSorts("SELECT id, count(*) FROM t1 GROUP BY id", 0, 0)
      checkAnswerAndShuffleSorts("SELECT id, max(c) FROM t1 GROUP BY id", 0, 0)
      checkAnswerAndShuffleSorts("SELECT c, count(*) FROM t1 GROUP BY c", 1, 0)
      checkAnswerAndShuffleSorts("SELECT c, max(c) FROM t1 GROUP BY c", 1, 2)
      checkAnswerAndShuffleSorts("select max(c) OVER (PARTITION BY id ORDER BY c) from t1", 0, 1)
      // TODO: it is a Spark issue for `WindowExec` which would required partition-by + and order-by
      //   without do distinct..
      checkAnswerAndShuffleSorts("select max(c) OVER (PARTITION BY id ORDER BY id) from t1", 0, 1)
      checkAnswerAndShuffleSorts("select sum(id) OVER (PARTITION BY c ORDER BY id) from t1", 1, 1)

      withSparkSQLConf("spark.sql.requireAllClusterKeysForDistribution" -> "false") {
        checkAnswerAndShuffleSorts("SELECT id, c, count(*) FROM t1 GROUP BY id, c", 0, 0)
      }
      withSparkSQLConf("spark.sql.requireAllClusterKeysForDistribution" -> "true") {
        checkAnswerAndShuffleSorts("SELECT id, c, count(*) FROM t1 GROUP BY id, c", 1, 0)
      }
    }
  }

  for (key <- Seq("id", "#id", "a.b", "a`b")) {
    test(s"Report scan output ordering - primary key $key") {
      assume(gteqSpark3_4)

      withTable("t") {
        val quotedKey = quote(key)
        sql(s"""CREATE TABLE t ($quotedKey STRING, seq INT)
               |TBLPROPERTIES ('primary-key'='seq,$key', 'bucket-key'='seq', 'bucket'='1')
               |""".stripMargin)
        // Prepare data through the table API to keep this test focused on scan output ordering.
        val writeBuilder = loadTable("t").newBatchWriteBuilder()
        val write = writeBuilder.newWrite()
        val commit = writeBuilder.newCommit()
        try {
          write.write(GenericRow.of(BinaryString.fromString("b"), 1))
          write.write(GenericRow.of(BinaryString.fromString("a"), 1))
          write.write(GenericRow.of(BinaryString.fromString("a"), 2))
          commit.commit(write.prepareCommit())
        } finally {
          write.close()
          commit.close()
        }

        for (preserve <- Seq(false, true); v2 <- Seq(false, true)) {
          withSparkSQLConf(
            "spark.paimon.scan.preserve-data-grouping" -> preserve.toString,
            "spark.sql.sources.v2.bucketing.enabled" -> v2.toString) {
            val df = sql(s"SELECT $quotedKey, seq FROM t")
            checkAnswer(df, Seq(Row("a", 1), Row("b", 1), Row("a", 2)))
            val scans = collect(df.queryExecution.executedPlan) {
              case batch: BatchScanExec if batch.scan.isInstanceOf[PaimonScan] =>
                batch.scan.asInstanceOf[PaimonScan]
            }
            assert(scans.size == 1)
            val scan = scans.head
            val ordering = scan.outputOrdering()
            if (preserve && v2) {
              val partitions = scan.inputPartitions
              assert(partitions.size == 1)
              assert(partitions.head.isInstanceOf[PaimonBucketedInputPartition])
              val splits = partitions.head.asInstanceOf[PaimonBucketedInputPartition].splits
              assert(splits.size == 1)
              assert(splits.head.asInstanceOf[DataSplit].dataFiles().size() == 1)
              assert(
                ordering
                  .map(_.expression().references().map(_.fieldNames().toSeq).toSeq)
                  .toSeq == Seq(Seq(Seq("seq")), Seq(Seq(key))))
              assert(ordering.forall(_.direction() == SortDirection.ASCENDING))
            } else {
              assert(ordering.isEmpty)
            }
          }
        }

        checkAnswerAndShuffleSorts(
          s"SELECT l.$quotedKey, l.seq FROM t l JOIN t r ON l.seq = r.seq AND l.$quotedKey = r.$quotedKey",
          0,
          0)
      }
    }
  }

  test("Report scan output ordering - rawConvertible") {
    assume(gteqSpark3_3)

    withTable("t") {
      spark.sql(
        "CREATE TABLE t (id INT, c STRING) TBLPROPERTIES ('primary-key' = 'id', 'bucket'='2', 'deletion-vectors.enabled'='true')")

      // one file case
      spark.sql(s"INSERT INTO t VALUES (1, 'x1'), (2, 'x3')")
      checkAnswerAndShuffleSorts("SELECT id, max(c) FROM t GROUP BY id", 0, 0)

      // generate some files
      (1.to(20)).foreach(i => spark.sql(s"INSERT INTO t VALUES ($i, 'x1'), ($i, 'x3'), ($i, 'x3')"))
      checkAnswerAndShuffleSorts("SELECT id, max(c) FROM t GROUP BY id", 0, 1)
    }
  }
}
