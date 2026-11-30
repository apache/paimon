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

import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.utils.Range

import org.apache.spark.sql.Row
import org.apache.spark.sql.paimon.Utils

import scala.collection.JavaConverters._

class NullBitmapGlobalIndexTest extends PaimonSparkTestBase {

  for {
    indexType <- Seq("btree", "bitmap")
    compressNulls <- Seq(false, true)
  } {
    test(
      s"null $indexType index survives incremental builds and refresh, compression=$compressNulls") {
      withTable("T", "S") {
        spark.sql("""
                    |CREATE TABLE T (id BIGINT, idx INT, p INT) PARTITIONED BY (p)
                    |TBLPROPERTIES (
                    |  'bucket' = '-1',
                    |  'row-tracking.enabled' = 'true',
                    |  'data-evolution.enabled' = 'true',
                    |  'global-index.enabled' = 'true',
                    |  'global-index.column-update-action' = 'IGNORE',
                    |  'scalar-index.search-mode' = 'fast')
                    |""".stripMargin)
        spark.sql("""
                    |INSERT INTO T SELECT id,
                    |  CASE WHEN id % 10 = 0 THEN CAST(id AS INT) ELSE NULL END,
                    |  CAST(id % 2 AS INT) FROM range(10000)
                    |""".stripMargin)

        def build(): Unit = {
          spark
            .sql(
              s"CALL sys.create_global_index(table => 'test.T', " +
                s"index_column => 'idx', index_type => '$indexType', " +
                "options => 'sorted-index.records-per-file=2000," +
                s"sorted-index.null-bitmap-shuffle.enabled=$compressNulls')")
            .collect()
        }

        def checkQueries(): Unit = {
          checkAnswer(sql("SELECT COUNT(*) FROM T WHERE idx IS NULL"), Seq(Row(9000L)))
          checkAnswer(sql("SELECT COUNT(*) FROM T WHERE idx IS NOT NULL"), Seq(Row(1000L)))
          checkAnswer(sql("SELECT id FROM T WHERE idx = 20"), Seq(Row(20L)))
          checkAnswer(
            sql("SELECT id FROM T WHERE idx BETWEEN 10 AND 30"),
            Seq(Row(10L), Row(20L), Row(30L)))
        }

        build()
        checkQueries()
        val table = loadTable("T")
        val files = table.store().newIndexFileHandler().scanEntries().asScala
        assert(files.map(_.indexFile().rowCount()).sum == 10000L)
        val snapshot = table.snapshotManager().latestSnapshot().id()
        build()
        assert(loadTable("T").snapshotManager().latestSnapshot().id() == snapshot)

        spark.sql("INSERT INTO T SELECT id, CAST(NULL AS INT), 2 FROM range(10000, 11000)")
        build()
        checkAnswer(sql("SELECT COUNT(*) FROM T WHERE idx IS NULL"), Seq(Row(10000L)))
        assert(
          loadTable("T")
            .store()
            .newIndexFileHandler()
            .scanEntries()
            .asScala
            .map(_.indexFile().rowCount())
            .sum == 11000L)

        spark.sql("CREATE TABLE S (id BIGINT, idx INT)")
        spark.sql("INSERT INTO S VALUES (1, 42)")
        spark.sql("""
                    |MERGE INTO T USING S ON T.id = S.id
                    |WHEN MATCHED THEN UPDATE SET T.idx = S.idx
                    |""".stripMargin)
        build()
        checkAnswer(sql("SELECT id FROM T WHERE idx = 42"), Seq(Row(1L)))
        checkAnswer(sql("SELECT COUNT(*) FROM T WHERE idx IS NULL"), Seq(Row(9999L)))
      }
    }
  }

  Seq("btree", "bitmap").foreach {
    indexType =>
      test(s"$indexType refresh skips a fully deleted row-ID range") {
        withTable("T") {
          sql("""CREATE TABLE T (id INT, idx INT, p INT) PARTITIONED BY (p) TBLPROPERTIES (
                |  'bucket' = '-1', 'row-tracking.enabled' = 'true',
                |  'data-evolution.enabled' = 'true', 'deletion-vectors.enabled' = 'true',
                |  'global-index.column-update-action' = 'IGNORE',
                |  'write-only' = 'true', 'scalar-index.search-mode' = 'fast')
                |""".stripMargin)
          sql("INSERT INTO T VALUES (0, NULL, 0)")
          sql("INSERT INTO T VALUES (1, 1, 1)")
          sql("INSERT INTO T SELECT /*+ COALESCE(1) */ * FROM VALUES (2, 2, 0), (3, 3, 0)")
          sql("INSERT INTO T VALUES (4, 4, 1)")
          sql("INSERT INTO T VALUES (5, 5, 0)")
          sql("DELETE FROM T WHERE id BETWEEN 2 AND 3")

          val table = loadTable("T")
          val deletedFiles = table.newSnapshotReader().read().dataSplits().asScala.flatMap {
            split =>
              Option(split.deletionFiles().orElse(null)).toSeq.flatMap {
                dvs =>
                  split.dataFiles().asScala.zip(dvs.asScala).collect {
                    case (file, dv)
                        if dv != null && java.lang.Long.valueOf(file.rowCount()) == dv
                          .cardinality() =>
                      file.nonNullRowIdRange()
                  }
              }
          }
          assert(deletedFiles.map(r => (r.from, r.to)).toSeq == Seq((2L, 3L)))

          def build(): Unit = {
            sql(
              "CALL sys.create_global_index(table => 'test.T', index_column => 'idx', " +
                s"index_type => '$indexType', partitions => 'p=0')").collect()
          }
          def indexFiles =
            table.store().newIndexFileHandler().scan(indexType).asScala.map(_.indexFile()).toList
          def namesByRange =
            indexFiles.map(file => (file.globalIndexMeta().rowRangeStart(), file.fileName())).toMap

          build()
          val before = indexFiles
          assert(
            before.map(_.globalIndexMeta().rowRange()).toSet == Set(
              new Range(0, 0),
              new Range(5, 5)))
          assert(before.map(_.rowCount()).sum == 2L)
          checkAnswer(sql("SELECT id FROM T WHERE p = 0 AND idx IS NULL"), Seq(Row(0)))
          checkAnswer(sql("SELECT id FROM T WHERE p = 0 AND idx >= 2"), Seq(Row(5)))
          val snapshot = table.snapshotManager().latestSnapshot().id()
          val sc = spark.sparkContext
          val group = s"sorted-index-refresh-$indexType"
          sc.setJobGroup(group, group)
          try {
            build()
          } finally {
            sc.clearJobGroup()
          }
          Utils.waitUntilEventEmpty(spark)
          assert(sc.statusTracker.getJobIdsForGroup(group).isEmpty)
          assert(table.snapshotManager().latestSnapshot().id() == snapshot)
          assert(indexFiles == before)

          val original = namesByRange
          sql("UPDATE T SET idx = 6 WHERE id = 5")
          build()
          val refreshed = namesByRange
          assert(refreshed.keySet == original.keySet)
          assert(refreshed(0L) == original(0L))
          assert(refreshed(5L) != original(5L))
          checkAnswer(sql("SELECT id FROM T WHERE p = 0 AND idx IS NULL"), Seq(Row(0)))
          checkAnswer(sql("SELECT id FROM T WHERE p = 0 AND idx = 5"), Seq.empty[Row])
          checkAnswer(sql("SELECT id FROM T WHERE p = 0 AND idx = 6"), Seq(Row(5)))
        }
      }

      test(s"$indexType build excludes deleted rows across disjoint ranges of one partition") {
        withTable("T") {
          sql("""
                |CREATE TABLE T (id INT, idx STRING, p INT) PARTITIONED BY (p)
                |TBLPROPERTIES (
                |  'bucket' = '-1', 'row-tracking.enabled' = 'true',
                |  'data-evolution.enabled' = 'true', 'deletion-vectors.enabled' = 'true',
                |  'scalar-index.search-mode' = 'fast')
                |""".stripMargin)
          sql("INSERT INTO T VALUES (1, 'deleted', 0), (2, 'kept-a', 0)")
          sql("INSERT INTO T VALUES (3, 'other-a', 1), (4, 'other-b', 1)")
          sql("INSERT INTO T VALUES (5, 'kept-b', 0), (6, 'deleted', 0)")
          sql("DELETE FROM T WHERE id IN (1, 6)")
          checkAnswer(sql("SELECT id FROM T WHERE p = 0"), Seq(Row(2), Row(5)))

          sql(
            "CALL sys.create_global_index(table => 'test.T', index_column => 'idx', " +
              s"index_type => '$indexType', partitions => 'p=0')")
          checkAnswer(sql("SELECT id FROM T WHERE p = 0 AND idx = 'deleted'"), Seq.empty[Row])
          checkAnswer(
            sql("SELECT id FROM T WHERE p = 0 AND idx IN ('kept-a', 'kept-b')"),
            Seq(Row(2), Row(5)))

          val files = loadTable("T").store().newIndexFileHandler().scan(indexType).asScala
          assert(files.map(_.indexFile().globalIndexMeta().rowRangeStart()).toSet == Set(0L, 4L))
          assert(files.map(_.indexFile().rowCount()).sum == 2L)
          val snapshot = loadTable("T").snapshotManager().latestSnapshot().id()
          sql(
            "CALL sys.create_global_index(table => 'test.T', index_column => 'idx', " +
              s"index_type => '$indexType', partitions => 'p=0')")
          assert(loadTable("T").snapshotManager().latestSnapshot().id() == snapshot)
          sql("ALTER TABLE T SET TBLPROPERTIES ('global-index.query-in-reader.enabled' = 'true')")
          checkAnswer(sql("SELECT id FROM T WHERE p = 0 AND idx = 'deleted'"), Seq.empty[Row])
          checkAnswer(
            sql("SELECT id FROM T WHERE p = 0 AND idx IN ('kept-a', 'kept-b')"),
            Seq(Row(2), Row(5)))
        }
      }
  }
}
