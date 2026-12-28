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

import org.apache.paimon.CoreOptions.BucketFunctionType
import org.apache.paimon.spark.{PaimonSparkTestBase, SparkTable}

import org.apache.spark.sql.Row
import org.apache.spark.sql.connector.catalog.TableCapability
import org.apache.spark.sql.connector.read.partitioning.{KeyGroupedPartitioning, UnknownPartitioning}
import org.apache.spark.sql.execution.CommandResultExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.datasources.v2.AppendDataExecV1
import org.apache.spark.sql.execution.exchange.ShuffleExchangeLike
import org.apache.spark.sql.execution.joins.ShuffledHashJoinExec

class CustomBucketFunctionTest extends PaimonSparkTestBase with AdaptiveSparkPlanHelper {

  private def createTable(name: String, primaryKey: Boolean, custom: Boolean = true): Unit = {
    val key = if (primaryKey) "'primary-key' = 'pt,id'," else ""
    val provider = if (custom) {
      "'bucket-function.provider' = 'spark-test-shifted',"
    } else {
      ""
    }
    sql(s"""CREATE TABLE $name (pt STRING, payload STRING, id INT)
           |PARTITIONED BY (pt) TBLPROPERTIES (
           |$key $provider 'bucket' = '4', 'bucket-key' = 'id')""".stripMargin)
  }

  test("custom provider does not advertise V2 write with the default bucket enum") {
    withSparkSQLConf("spark.paimon.write.use-v2-write" -> "true") {
      withTable("custom_bucket", "default_bucket") {
        createTable("custom_bucket", primaryKey = true)
        createTable("default_bucket", primaryKey = true, custom = false)
        val table = loadTable("custom_bucket")
        assert(table.coreOptions().bucketFunctionType() == BucketFunctionType.DEFAULT)
        assert(SparkTable(loadTable("default_bucket")).useV2Write)
        assert(!SparkTable(table).useV2Write)
        assert(!SparkTable(table).capabilities().contains(TableCapability.BATCH_WRITE))
      }
    }
  }

  for (primaryKey <- Seq(false, true); useV2 <- Seq(false, true)) {
    test(s"custom provider assigns persisted buckets: primaryKey=$primaryKey, useV2=$useV2") {
      withSparkSQLConf("spark.paimon.write.use-v2-write" -> useV2.toString) {
        withTable("custom_bucket") {
          createTable("custom_bucket", primaryKey)
          val inserted = sql("""INSERT INTO custom_bucket VALUES
                               |('p', 'a', 0), ('p', 'b', 1),
                               |('q', 'c', 2), ('q', 'd', 3)""".stripMargin)
          val plan = inserted.queryExecution.executedPlan
            .asInstanceOf[CommandResultExec]
            .commandPhysicalPlan
          assert(collect(plan) { case append: AppendDataExecV1 => append }.size == 1)
          // The provider maps id 0,1,2,3 to buckets 1,2,3,0, respectively.
          checkAnswer(
            sql("SELECT id, __paimon_bucket FROM custom_bucket"),
            Seq(Row(0, 1), Row(1, 2), Row(2, 3), Row(3, 0)))
          // Equality pruning must agree with the writer's provider-based assignment.
          checkAnswer(sql("SELECT payload FROM custom_bucket WHERE id = 0"), Row("a"))
        }
      }
    }
  }

  test("custom provider without a grouping ID does not advertise bucket partitioning") {
    assume(gteqSpark3_3)
    withSparkSQLConf(
      "spark.paimon.write.use-v2-write" -> "false",
      "spark.paimon.scan.preserve-data-grouping" -> "true",
      "spark.sql.sources.v2.bucketing.enabled" -> "true") {
      withTable("custom_bucket", "default_bucket") {
        createTable("custom_bucket", primaryKey = true)
        createTable("default_bucket", primaryKey = true, custom = false)
        Seq("custom_bucket", "default_bucket").foreach {
          name => sql(s"INSERT INTO $name VALUES ('p', 'a', 0), ('p', 'b', 1)")
        }
        assert(
          getPaimonScan("SELECT * FROM default_bucket").outputPartitioning
            .isInstanceOf[KeyGroupedPartitioning])
        val scan = getPaimonScan("SELECT * FROM custom_bucket")
        assert(scan.outputPartitioning.isInstanceOf[UnknownPartitioning])
        if (gteqSpark3_4) {
          assert(scan.outputOrdering().isEmpty)
        }
      }
    }
  }

  test("hash joins use only compatible custom bucket layouts") {
    assume(gteqSpark3_3)
    withSparkSQLConf(
      "spark.sql.adaptive.enabled" -> "false",
      "spark.sql.autoBroadcastJoinThreshold" -> "-1",
      "spark.paimon.scan.preserve-data-grouping" -> "true",
      "spark.sql.sources.v2.bucketing.enabled" -> "true",
      "spark.sql.sources.v2.bucketing.shuffle.enabled" -> "false"
    ) {
      withTable("lhs", "rhs", "shifted", "reverse", "rescaled", "builtin") {
        def create(
            name: String,
            shift: Int,
            buckets: Int,
            primary: Boolean = false,
            provider: String = "spark-test-shifted"): Unit = {
          val key = if (primary) "'primary-key' = 'id'," else ""
          val custom = if (shift == 0) {
            ""
          } else {
            s"'bucket-function.provider'='$provider', 'test.bucket-shift'='$shift',"
          }
          sql(s"""CREATE TABLE $name (id INT, payload STRING) TBLPROPERTIES (
                 |$key $custom 'bucket'='$buckets', 'bucket-key'='id')""".stripMargin)
          // Both bucket counts and both shifts populate the same four physical bucket IDs.
          sql(s"INSERT INTO $name VALUES (0, 'a'), (1, 'b'), (2, 'c'), (7, 'd')")
        }

        create("lhs", 1, 4, primary = true)
        create("rhs", 1, 4)
        create("shifted", 2, 4)
        create("reverse", 1, 4, provider = "spark-test-reverse")
        create("rescaled", 1, 8)
        create("builtin", 0, 4)

        def checkJoin(right: String, exchanges: Int): Unit = {
          val df = sql(s"""SELECT /*+ SHUFFLE_HASH(r) */ l.id, r.payload
                          |FROM lhs l JOIN $right r ON l.id = r.id""".stripMargin)
          checkAnswer(df, Seq(Row(0, "a"), Row(1, "b"), Row(2, "c"), Row(7, "d")))
          val plan = df.queryExecution.executedPlan
          assert(collect(plan) { case join: ShuffledHashJoinExec => join }.size == 1, plan)
          assert(collect(plan) { case e: ShuffleExchangeLike => e }.size == exchanges, plan)
        }

        checkJoin("rhs", 0)
        checkJoin("shifted", 2)
        checkJoin("reverse", 2)
        checkJoin("rescaled", 2)
        checkJoin("builtin", 2)
        val scan = getPaimonScan("SELECT * FROM lhs")
        assert(scan.outputPartitioning.isInstanceOf[KeyGroupedPartitioning])
        if (gteqSpark3_4) {
          assert(scan.outputOrdering().isEmpty)
        }
        withSparkSQLConf("spark.paimon.scan.preserve-data-grouping" -> "false") {
          checkJoin("rhs", 2)
        }
        withSparkSQLConf("spark.sql.sources.v2.bucketing.shuffle.enabled" -> "true") {
          assert(
            getPaimonScan("SELECT * FROM lhs").outputPartitioning
              .isInstanceOf[UnknownPartitioning])
        }
        // An ALTER does not rewrite the four-bucket files that the scan actually reads.
        sql("ALTER TABLE rhs SET TBLPROPERTIES ('bucket' = '8')")
        checkJoin("rhs", 0)
      }
    }
  }

  for (bucketFunction <- Seq("mod", "hive")) {
    test(s"$bucketFunction scan does not advertise default bucket partitioning") {
      assume(gteqSpark3_3)
      withSparkSQLConf(
        "spark.paimon.write.use-v2-write" -> "false",
        "spark.paimon.scan.preserve-data-grouping" -> "true",
        "spark.sql.sources.v2.bucketing.enabled" -> "true") {
        withTable("typed_bucket") {
          sql(s"""CREATE TABLE typed_bucket (id INT, payload STRING) TBLPROPERTIES (
                 |'primary-key' = 'id', 'bucket' = '4',
                 |'bucket-function.type' = '$bucketFunction')""".stripMargin)
          sql("INSERT INTO typed_bucket VALUES (0, 'a'), (1, 'b'), (2, 'c'), (3, 'd')")
          val scan = getPaimonScan("SELECT * FROM typed_bucket")
          assert(scan.outputPartitioning.isInstanceOf[UnknownPartitioning])
          checkAnswer(sql("SELECT payload FROM typed_bucket WHERE id = 1"), Row("b"))
        }
      }
    }
  }
}
