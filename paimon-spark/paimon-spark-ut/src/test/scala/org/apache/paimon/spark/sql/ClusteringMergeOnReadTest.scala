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

import org.apache.paimon.spark.{PaimonBucketedInputPartition, PaimonScan, PaimonSparkTestBase}
import org.apache.paimon.table.source.DataSplit

import org.apache.spark.sql.Row
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec

class ClusteringMergeOnReadTest extends PaimonSparkTestBase {

  private val levelZeroFileCountQuery = "SELECT COUNT(*) FROM `T$files` WHERE level = 0"

  test("merge clustered data and uncompacted updates and deletes by primary key") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, c INT, v STRING)
            |TBLPROPERTIES (
            |  'primary-key' = 'id',
            |  'bucket' = '1',
            |  'pk-clustering-override' = 'true',
            |  'clustering.columns' = 'c',
            |  'deletion-vectors.enabled' = 'true',
            |  'deletion-vectors.merge-on-read' = 'true',
            |  'source.split.target-size' = '1 b'
            |)
            |""".stripMargin)

      sql("INSERT INTO T VALUES (1, 300, 'old'), (2, 200, 'old'), (3, 100, 'delete')")
      sql("INSERT INTO T VALUES (2, 250, 'keep')")
      checkAnswer(sql("SELECT MIN(level), MAX(level) FROM `T$files`"), Row(1, 1))
      checkAnswer(sql("SELECT SUM(deleted_record_count) FROM `T$partitions`"), Row(1L))

      sql("ALTER TABLE T SET TBLPROPERTIES ('write-only' = 'true')")
      sql("INSERT INTO T VALUES (1, 10, 'new'), (3, 30, 'pending-delete'), (4, 400, 'insert')")
      checkAnswer(sql(levelZeroFileCountQuery), Row(1L))
      checkAnswer(sql("SELECT v FROM T WHERE id = 3"), Row("pending-delete"))
      sql("DELETE FROM T WHERE id = 3")
      checkAnswer(sql("SELECT MIN(level), MAX(level) FROM `T$files`"), Row(0, 1))
      checkAnswer(sql(levelZeroFileCountQuery), Row(2L))
      checkAnswer(sql("SELECT SUM(deleteRowCount) FROM `T$files` WHERE level = 0"), Row(1L))

      val expected = Seq(Row(1, 10, "new"), Row(2, 250, "keep"), Row(4, 400, "insert"))
      checkAnswer(sql("SELECT * FROM T"), expected)
      checkAnswer(sql("SELECT COUNT(*) FROM T"), Row(3))
      checkAnswer(sql("SELECT v FROM T WHERE id = 1"), Row("new"))
      checkAnswer(sql("SELECT v FROM T WHERE id = 2"), Row("keep"))
      checkAnswer(sql("SELECT v FROM T WHERE c = 10"), Row("new"))
      checkAnswer(sql("SELECT v FROM T WHERE c = 30"), Seq.empty[Row])
      checkAnswer(sql("SELECT v FROM T WHERE c = 300"), Seq.empty[Row])
      checkAnswer(sql("SELECT v FROM T WHERE c = 100"), Seq.empty[Row])

      if (gteqSpark3_4) {
        withSparkSQLConf(
          "spark.sql.sources.v2.bucketing.enabled" -> "true",
          "spark.paimon.scan.preserve-data-grouping" -> "true") {
          val scans = sql("SELECT * FROM T").queryExecution.executedPlan.collect {
            case batch: BatchScanExec if batch.scan.isInstanceOf[PaimonScan] =>
              batch.scan.asInstanceOf[PaimonScan]
          }
          assert(scans.size == 1)
          val scan = scans.head
          assert(scan.inputPartitions.size == 1)
          val partition = scan.inputPartitions.head.asInstanceOf[PaimonBucketedInputPartition]
          assert(partition.splits.size == 1)
          assert(!partition.splits.head.asInstanceOf[DataSplit].rawConvertible())
          assert(scan.outputOrdering().isEmpty)
        }
      }

      sql("ALTER TABLE T SET TBLPROPERTIES ('write-only' = 'false')")
      sql("CALL sys.compact(table => 'T')")
      checkAnswer(sql("SELECT MIN(level), MAX(level) FROM `T$files`"), Row(1, 1))
      checkAnswer(sql("SELECT * FROM T"), expected)
    }
  }

  test("merge a spillable level-0 index with clustered first-row data") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id BIGINT, c STRING)
            |TBLPROPERTIES (
            |  'primary-key' = 'id',
            |  'bucket' = '1',
            |  'pk-clustering-override' = 'true',
            |  'clustering.columns' = 'c',
            |  'merge-engine' = 'first-row',
            |  'deletion-vectors.enabled' = 'true'
            |)
            |""".stripMargin)
      sql("INSERT INTO T VALUES (1, 'original-1'), (2, 'original-2')")
      sql("ALTER TABLE T SET TBLPROPERTIES ('write-only' = 'true')")
      sql("INSERT INTO T SELECT id, concat('pending-', id) FROM range(1, 601)")
      checkAnswer(sql("SELECT MIN(level), MAX(level) FROM `T$files`"), Row(0, 1))
      checkAnswer(sql(levelZeroFileCountQuery), Row(1L))
      checkAnswer(sql("SELECT COUNT(*) FROM T"), Row(2))

      withSparkSQLConf(
        "spark.paimon.deletion-vectors.merge-on-read" -> "true",
        "spark.paimon.sort-spill-buffer-size" -> "64 kb") {
        checkAnswer(sql("SELECT COUNT(*) FROM T"), Row(600))
        checkAnswer(
          sql("SELECT c FROM T WHERE id IN (1, 2)"),
          Seq(Row("original-1"), Row("original-2")))
        checkAnswer(sql("SELECT c FROM T WHERE c = 'pending-1'"), Seq.empty[Row])
        checkAnswer(sql("SELECT c FROM T WHERE id = 600"), Row("pending-600"))

        sql("INSERT INTO T VALUES (3, 'later-3'), (601, 'pending-601')")
        checkAnswer(sql(levelZeroFileCountQuery), Row(2L))
        checkAnswer(sql("SELECT SUM(record_count) FROM `T$files` WHERE level = 0"), Row(602L))
        checkAnswer(sql("SELECT COUNT(*) FROM T"), Row(601))
        checkAnswer(sql("SELECT c FROM T WHERE id = 3"), Row("pending-3"))
        checkAnswer(sql("SELECT c FROM T WHERE c = 'later-3'"), Seq.empty[Row])
      }
    }
  }

  test("disjoint clustered and level-0 files retain physical row metadata") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, c INT)
            |TBLPROPERTIES (
            |  'primary-key' = 'id',
            |  'bucket' = '1',
            |  'pk-clustering-override' = 'true',
            |  'clustering.columns' = 'c',
            |  'deletion-vectors.enabled' = 'true',
            |  'deletion-vectors.merge-on-read' = 'true',
            |  'source.split.target-size' = '1 b'
            |)
            |""".stripMargin)
      sql("INSERT INTO T VALUES (10, 20)")
      sql("ALTER TABLE T SET TBLPROPERTIES ('write-only' = 'true')")
      sql("INSERT INTO T VALUES (20, 200)")
      checkAnswer(sql("SELECT MIN(level), MAX(level) FROM `T$files`"), Row(0, 1))
      checkAnswer(sql(levelZeroFileCountQuery), Row(1L))
      val metadataQuery = "SELECT id, __paimon_file_path IS NOT NULL, __paimon_row_index FROM T"
      checkAnswer(sql(metadataQuery), Seq(Row(10, true, 0L), Row(20, true, 0L)))

      sql("INSERT INTO T VALUES (30, 300)")
      checkAnswer(sql(levelZeroFileCountQuery), Row(2L))
      checkAnswer(sql(metadataQuery), Seq(Row(10, true, 0L), Row(20, true, 0L), Row(30, true, 0L)))
    }
  }
}
