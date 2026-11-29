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

import org.apache.spark.sql.Row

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
