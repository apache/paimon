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

package org.apache.paimon.spark.procedure

import org.apache.paimon.Snapshot.CommitKind
import org.apache.paimon.spark.PaimonSparkTestBase

import org.apache.spark.sql.Row
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.streaming.StreamTest

import scala.collection.JavaConverters._

/** End-to-end test for building and querying a partitioned exact FM global index. */
class FMGlobalIndexProcedureTest extends PaimonSparkTestBase with StreamTest {

  test("create and query exact fm global index") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT, content STRING)
                  |TBLPROPERTIES (
                  |  'bucket' = '-1',
                  |  'global-index.row-count-per-shard' = '10000',
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true')
                  |""".stripMargin)
      spark.sql("""
                  |INSERT INTO T VALUES
                  |  (0, 'abcdef'),
                  |  (1, 'abcXXbcdXXcdeXXdef'),
                  |  (2, NULL),
                  |  (3, 'tail-abcdef-tail'),
                  |  (4, 'zzabzz'),
                  |  (5, 'ab'),
                  |  (6, '你好世界')
                  |""".stripMargin)

      val output = spark
        .sql(
          "CALL sys.create_global_index(" +
            "table => 'test.T', index_column => 'content', index_type => 'fm', " +
            "options => 'fm-index.partition-row-count=2')")
        .collect()
        .head
      assert(output.getBoolean(0))

      val entries = loadTable("T")
        .store()
        .newIndexFileHandler()
        .scanEntries()
        .asScala
        .map(_.indexFile())
        .filter(_.indexType() == "fm")
      assert(entries.nonEmpty)
      assert(entries.map(_.rowCount()).sum == 7L)

      checkAnswer(
        spark.table("T").where(col("content").contains("abcdef")).select("id"),
        Seq(Row(0), Row(3)))
      checkAnswer(
        spark.table("T").where(col("content").contains("ab")).select("id"),
        Seq(Row(0), Row(1), Row(3), Row(4), Row(5)))
      checkAnswer(spark.table("T").where(col("content").contains("好")).select("id"), Seq(Row(6)))
      checkAnswer(
        spark
          .table("T")
          .where(col("content").contains("abc") && col("content").contains("def"))
          .select("id"),
        Seq(Row(0), Row(1), Row(3)))
    }
  }

  test("compact fm indexes on an append table without data evolution") {
    withTable("T") {
      spark.sql("""CREATE TABLE T (content STRING) TBLPROPERTIES (
                  |  'bucket' = '-1', 'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'false')""".stripMargin)
      val args = "(table => 'test.T', index_column => 'content', index_type => 'fm')"
      def appendAndIndex(value: String): Unit = {
        spark.sql(s"INSERT INTO T VALUES ('$value')")
        spark.sql(s"CALL sys.create_global_index$args").collect()
      }
      appendAndIndex("first")
      appendAndIndex("second")
      val table = loadTable("T")
      def files = table.store().newIndexFileHandler().scan("fm").asScala
      assert(files.size == 2)
      spark.sql(s"CALL sys.compact_global_index$args").collect()
      assert(files.map(_.indexFile().rowCount()) == Seq(2L))

      def checkSkipped(expectedFiles: Int): Unit = {
        val before = table.snapshotManager().latestSnapshot().id()
        assert(files.size == expectedFiles)
        spark.sql(s"CALL sys.compact_global_index$args").collect()
        assert(table.snapshotManager().latestSnapshot().id() == before)
      }

      // Compacted append files store row IDs in the data instead of firstRowId.
      appendAndIndex("third")
      spark.sql("CALL sys.compact(table => 'test.T', options => 'compaction.min.file-num=2')")
      checkSkipped(2)
      appendAndIndex("fourth")
      checkSkipped(3)
    }
  }

  test("create fm global index after deletion-vector deletes") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT, content STRING)
                  |TBLPROPERTIES (
                  |  'bucket' = '-1',
                  |  'global-index.row-count-per-shard' = '10000',
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true',
                  |  'deletion-vectors.enabled' = 'true')
                  |""".stripMargin)
      spark.sql("""
                  |INSERT INTO T VALUES
                  |  (0, 'keep-prefix'),
                  |  (1, 'deleted-middle'),
                  |  (2, 'needle-middle'),
                  |  (3, NULL),
                  |  (4, 'keep-tail'),
                  |  (5, 'needle-tail'),
                  |  (6, 'deleted-tail')
                  |""".stripMargin)
      spark.sql("DELETE FROM T WHERE id IN (1, 6)")

      def build(procedure: String): Unit = {
        val output = spark
          .sql(
            s"CALL sys.$procedure(" +
              "table => 'test.T', index_column => 'content', index_type => 'fm', " +
              "options => 'fm-index.partition-row-count=2,commit.user-prefix=custom')")
          .collect()
          .head
        assert(output.getBoolean(0))
      }
      build("create_global_index")

      val entries = loadTable("T")
        .store()
        .newIndexFileHandler()
        .scanEntries()
        .asScala
        .map(_.indexFile())
        .filter(_.indexType() == "fm")
      assert(entries.nonEmpty)
      // The index retains the stable physical row-id range, including rows hidden by DVs.
      assert(entries.map(_.rowCount()).sum == 7L)

      checkAnswer(
        spark.table("T").where(col("content").contains("needle")).select("id"),
        Seq(Row(2), Row(5)))
      checkAnswer(
        spark.table("T").where(col("content").contains("deleted")).select("id"),
        Seq.empty)

      spark.sql("INSERT INTO T VALUES (7, 'needle-new')")
      build("create_global_index")
      spark.sql("INSERT INTO T VALUES (8, 'needle-unindexed')")
      build("compact_global_index")
      val table = loadTable("T")
      val snapshot = table.snapshotManager().latestSnapshot()
      assert(snapshot.commitKind() == CommitKind.COMPACT)
      assert(snapshot.commitUser().startsWith("custom_"))
      val compacted = table.store().newIndexFileHandler().scan("fm").asScala
      assert(compacted.map(_.indexFile().rowCount()).sum == 8L)
      assert(compacted.forall(_.indexFile().globalIndexMeta().rowRangeEnd() == 7L))
      build("create_global_index")
      val rebuilt = loadTable("T").store().newIndexFileHandler().scan("fm").asScala
      assert(rebuilt.map(_.indexFile().rowCount()).sum == 9L)
      checkAnswer(
        spark.table("T").where(col("content").contains("needle")).select("id"),
        Seq(Row(2), Row(5), Row(7), Row(8)))
      checkAnswer(
        spark.table("T").where(col("content").contains("deleted")).select("id"),
        Seq.empty)
    }
  }
}
