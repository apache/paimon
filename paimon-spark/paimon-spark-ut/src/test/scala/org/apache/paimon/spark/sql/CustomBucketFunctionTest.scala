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
import org.apache.paimon.spark.catalog.functions.PaimonFunctions

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.analysis.NoSuchFunctionException
import org.apache.spark.sql.connector.catalog.{FunctionCatalog, Identifier, TableCapability}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.connector.read.partitioning.{KeyGroupedPartitioning, UnknownPartitioning}
import org.apache.spark.sql.execution.CommandResultExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.datasources.v2.{AppendDataExecV1, BatchScanExec}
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

  test("custom provider with mutable options does not advertise bucket partitioning") {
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

  private val grouping = "spark.paimon.scan.preserve-data-grouping"
  private val shuffle = "spark.sql.sources.v2.bucketing.shuffle.enabled"
  private val ids = Seq(0, 1, 2, 7)

  private def withGroupedScans(f: => Unit): Unit = {
    assume(gteqSpark3_3)
    withSparkSQLConf(
      "spark.sql.adaptive.enabled" -> "false",
      "spark.sql.autoBroadcastJoinThreshold" -> "-1",
      grouping -> "true",
      "spark.sql.sources.v2.bucketing.enabled" -> "true",
      shuffle -> "false"
    )(f)
  }

  private def createJoinTable(
      name: String,
      provider: String = "spark-test-fixed",
      buckets: Int = 4,
      primary: Boolean = false,
      shift: Int = 1): Unit = {
    val key = if (primary) "'primary-key' = 'id'," else ""
    val custom = if (provider.isEmpty) "" else s"'bucket-function.provider'='$provider',"
    sql(s"""CREATE TABLE $name (id INT, payload STRING) TBLPROPERTIES (
           |$key $custom 'test.bucket-shift'='$shift',
           |'bucket'='$buckets', 'bucket-key'='id')""".stripMargin)
    sql(s"INSERT INTO $name VALUES (0, 'a'), (1, 'b'), (2, 'c'), (7, 'd')")
  }

  private def checkJoin(right: String, exchanges: Int): Unit = {
    val df = sql(s"""SELECT /*+ SHUFFLE_HASH(r) */ l.id, r.payload
                    |FROM lhs l JOIN $right r ON l.id = r.id""".stripMargin)
    checkAnswer(df, Seq(Row(0, "a"), Row(1, "b"), Row(2, "c"), Row(7, "d")))
    val plan = df.queryExecution.executedPlan
    assert(collect(plan) { case join: ShuffledHashJoinExec => join }.size == 1, plan)
    assert(collect(plan) { case e: ShuffleExchangeLike => e }.size == exchanges, plan)
  }

  test("load custom bucket transforms only in Spark's empty namespace") {
    withGroupedScans {
      withTable("lhs") {
        createJoinTable("lhs")
        val scan = getPaimonScan("SELECT id FROM lhs")
        val partitioning = scan.outputPartitioning.asInstanceOf[KeyGroupedPartitioning]
        val name = partitioning.keys().head.asInstanceOf[Transform].name()
        val catalog = spark.sessionState.catalogManager.currentCatalog.asInstanceOf[FunctionCatalog]
        val ident = Identifier.of(Array.empty, name)

        assert(PaimonFunctions.load(ident, catalog.name()).name() == name)
        assert(catalog.loadFunction(ident).name() == name)
        assert(!catalog.listFunctions(Array.empty).exists(_.name() == name))
        assertThrows[NoSuchFunctionException] {
          catalog.loadFunction(Identifier.of(Array("sys"), name))
        }
        assertThrows[NoSuchFunctionException] {
          catalog.loadFunction(Identifier.of(Array.empty, name + "_invalid"))
        }
        assert(catalog.loadFunction(Identifier.of(Array("sys"), "bucket")).name() == "bucket")
      }
    }
  }

  test("hash joins use only compatible custom bucket layouts") {
    withGroupedScans {
      withTable("lhs", "rhs", "shifted", "reverse", "rescaled", "builtin") {
        createJoinTable("lhs", primary = true)
        createJoinTable("rhs")
        createJoinTable("shifted", "spark-test-shifted", shift = 2)
        createJoinTable("reverse", "spark-test-reverse")
        createJoinTable("rescaled", buckets = 8)
        createJoinTable("builtin", provider = "")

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
        withSparkSQLConf(grouping -> "false") {
          checkJoin("rhs", 2)
        }
        // An ALTER does not rewrite the four-bucket files that the scan actually reads.
        sql("ALTER TABLE rhs SET TBLPROPERTIES ('bucket' = '8')")
        checkJoin("rhs", 0)
      }
    }
  }

  test("read overrides and altered provider options cannot relabel existing buckets") {
    withGroupedScans {
      withTable("lhs", "shifted") {
        createJoinTable("lhs", "spark-test-shifted")
        createJoinTable("shifted", "spark-test-shifted", shift = 2)
        Seq("false", "true").foreach {
          enabled =>
            withSparkSQLConf(grouping -> enabled) {
              withTempView("overridden") {
                spark.read
                  .option("test.bucket-shift", "1")
                  .table("shifted")
                  .createOrReplaceTempView("overridden")
                checkJoin("overridden", 2)
              }
            }
        }
        sql("ALTER TABLE shifted SET TBLPROPERTIES ('test.bucket-shift' = '1')")
        withSparkSQLConf(grouping -> "false") {
          checkJoin("shifted", 2)
        }
        checkJoin("shifted", 2)
      }
    }
  }

  for (provider <- Seq("spark-test-shifted", "spark-test-fixed")) {
    test(s"fallback scans retain all join and aggregate rows for $provider") {
      withGroupedScans {
        withTable("lhs", "f") {
          createJoinTable("lhs", provider)
          sql(s"""CREATE TABLE f (id INT, pt STRING) PARTITIONED BY (pt) TBLPROPERTIES (
                 |'bucket'='4', 'bucket-key'='id', 'bucket-function.provider'='$provider',
                 |'test.bucket-shift'='1')""".stripMargin)
          sql("CALL sys.create_branch('test.f', 'other')")
          sql("ALTER TABLE `f$branch_other` SET TBLPROPERTIES ('test.bucket-shift'='2')")
          sql("INSERT INTO f VALUES (0, 'a'), (1, 'a'), (2, 'a'), (7, 'a')")
          sql("INSERT INTO `f$branch_other` VALUES (0, 'z'), (1, 'z'), (2, 'z'), (7, 'z')")
          sql("ALTER TABLE f SET TBLPROPERTIES ('scan.fallback-branch'='other')")

          // Even an otherwise eligible static provider must not group fallback splits.
          assert(
            getPaimonScan("SELECT id FROM f").outputPartitioning
              .isInstanceOf[UnknownPartitioning])
          Seq("false", "true").foreach {
            enabled =>
              withSparkSQLConf(grouping -> enabled) {
                checkAnswer(
                  sql("SELECT l.id, f.pt FROM lhs l JOIN f ON l.id = f.id"),
                  ids.flatMap(id => Seq(Row(id, "a"), Row(id, "z"))))
                checkAnswer(
                  sql("SELECT id, count(*) FROM f GROUP BY id"),
                  ids.map(id => Row(id, 2L)))
              }
          }
        }
      }
    }
  }

  if (gteqSpark3_3 && !gteqSpark3_4) {
    test("Spark 3.3 can prune the last split in a custom bucket") {
      withGroupedScans {
        withSparkSQLConf(
          "spark.sql.optimizer.dynamicPartitionPruning.enabled" -> "true",
          "spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly" -> "false",
          "spark.sql.optimizer.dynamicPartitionPruning.useStats" -> "false",
          "spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio" -> "100"
        ) {
          withTable("filt") {
            sql("""CREATE TABLE filt (id INT, flag INT, pt STRING) PARTITIONED BY (pt)
                  |TBLPROPERTIES ('bucket'='4', 'bucket-key'='id',
                  |'bucket-function.provider'='spark-test-fixed')""".stripMargin)
            sql("INSERT INTO filt VALUES (0, 1, 'a'), (1, 0, 'z')")
            Seq("false", "true").foreach {
              enabled =>
                withSparkSQLConf(grouping -> enabled) {
                  val df =
                    sql("SELECT a.id, b.id FROM filt a JOIN filt b ON a.pt=b.pt WHERE a.flag=1")
                  checkAnswer(df, Row(0, 0))
                  val plan = df.queryExecution.executedPlan
                  val scans = collect(plan) { case scan: BatchScanExec => scan }
                  assert(scans.exists(_.runtimeFilters.nonEmpty), plan)
                }
            }
          }
        }
      }
    }
  }

  if (gteqSpark4_0) {
    test("Spark 4 can evaluate the custom transform when shuffle is enabled after binding") {
      withGroupedScans {
        withTable("lhs") {
          createJoinTable("lhs")
          val query = """SELECT l.id FROM lhs l
                        |JOIN (SELECT CAST(id AS INT) AS k FROM range(0, 8, 1, 2)) r
                        |ON l.id = r.k""".stripMargin
          def checkShuffle(initial: Boolean, execute: Boolean): Unit = {
            withSparkSQLConf(shuffle -> initial.toString) {
              val df = sql(query)
              df.queryExecution.optimizedPlan
              withSparkSQLConf(shuffle -> execute.toString) {
                assert(df.collect().map(_.getInt(0)).sorted.toSeq == ids)
                val plan = df.queryExecution.executedPlan
                val exchanges = collect(plan) { case e: ShuffleExchangeLike => e }
                assert(exchanges.size == (if (execute) 1 else 2), plan)
              }
            }
          }

          checkShuffle(initial = false, execute = false)
          checkShuffle(initial = true, execute = true)
          checkShuffle(initial = false, execute = true)
        }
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
