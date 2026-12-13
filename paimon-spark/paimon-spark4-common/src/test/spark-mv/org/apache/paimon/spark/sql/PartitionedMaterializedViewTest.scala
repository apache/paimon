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

import org.apache.paimon.table.source.{DataSplit, ScanMode}

import org.apache.spark.sql.Row
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog}

import scala.collection.JavaConverters._

class PartitionedMaterializedViewTest extends DataEvolutionMaterializedQueryTestBase {

  test("refresh a projection in the output partitions changed by append, overwrite and drop") {
    withSQLConf("spark.sql.caseSensitive" -> "false") {
      withTable("events", "pose_mv") {
        sql("""CREATE TABLE events (v INT, p STRING) PARTITIONED BY (p)
              |TBLPROPERTIES ('write-only' = 'true')""".stripMargin)
        insertEvents("(7, 'a'), (7, 'b'), (7, 'keep')")
        val definition = "SELECT v, p AS dt FROM events"
        sql(s"CREATE MATERIALIZED VIEW pose_mv PARTITIONED BY (`DT`) AS $definition")
        val target = table("pose_mv")
        assert(target.partitionKeys().asScala.toSeq == Seq("dt"))
        val catalog = spark.sessionState.catalogManager.currentCatalog.asInstanceOf[TableCatalog]
        val view = catalog.loadTable(Identifier.of(Array(dbName0), "pose_mv"))
        assert(view.partitioning().map(_.describe()).toSeq == Seq("dt"))
        val unchanged = targetSql("SELECT dt, _ROW_ID FROM pose_mv WHERE dt = 'keep'").head()
        val oldSplit = target
          .newScan()
          .plan()
          .splits()
          .asScala
          .map(_.asInstanceOf[DataSplit])
          .find(_.partition().getString(0).toString == "keep")
          .get
        val base = targetSnapshot

        sql("ALTER TABLE events DROP PARTITION (p = 'a')")
        sql("INSERT OVERWRITE TABLE events PARTITION (p = 'b') SELECT * FROM VALUES (70), (70)")
        insertEvents("(8, 'c')")
        val refreshed = withUnavailableDataFile(target, oldSplit.dataFiles().get(0).fileName()) {
          sql("REFRESH MATERIALIZED VIEW pose_mv")
          targetSnapshot
        }
        assert(refreshed.id() == base.id() + 1L)
        assert(checkQueryRefresh("*", definition, Seq("events")).id() == refreshed.id())
        val writtenPartitions = target
          .store()
          .newScan()
          .withSnapshot(refreshed)
          .withKind(ScanMode.DELTA)
          .readFileIterator()
          .asScala
          .map(_.partition().getString(0).toString)
          .toSet
        assert(writtenPartitions == Set("b", "c"))
        checkAnswer(
          sql("SELECT * FROM pose_mv"),
          Seq(Row(70, "b"), Row(70, "b"), Row(8, "c"), Row(7, "keep")))
        checkAnswer(targetSql("SELECT dt, _ROW_ID FROM pose_mv WHERE dt = 'keep'"), unchanged)
      }
    }
  }

  test("move a grouped result when its output partition value changes") {
    withTable("events", "pose_mv") {
      sql("""CREATE TABLE events (k INT, v INT, p INT) PARTITIONED BY (p)
            |TBLPROPERTIES ('write-only' = 'true')""".stripMargin)
      insertEvents("(1, 10, 1), (1, 20, 2), (2, 9, 3)")
      val definition = "SELECT k, MAX(p) AS dt, SUM(v) AS total FROM events GROUP BY k"
      sql(s"CREATE MATERIALIZED VIEW pose_mv PARTITIONED BY (dt) AS $definition")
      val unchanged = targetSql("SELECT k, _ROW_ID FROM pose_mv WHERE k = 2").head()

      sql("ALTER TABLE events DROP PARTITION (p = 2)")
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 1, 10L), Row(2, 3, 9L)))
      checkAnswer(targetSql("SELECT k, _ROW_ID FROM pose_mv WHERE k = 2"), unchanged)
    }
  }

  test("refresh every target partition that can join to an overwritten source partition") {
    withTable("events", "annotations", "pose_mv") {
      sql("""CREATE TABLE events (k INT, p INT) PARTITIONED BY (p)
            |TBLPROPERTIES ('write-only' = 'true')""".stripMargin)
      sql("""CREATE TABLE annotations (k INT, v INT, p INT) PARTITIONED BY (p)
            |TBLPROPERTIES ('write-only' = 'true')""".stripMargin)
      insertEvents("(7, 1), (7, 2), (9, 3)")
      sql("INSERT INTO annotations VALUES (7, 10, 4), (9, 11, 5)")
      val definition = """SELECT e.k, e.p AS dt, a.v FROM events e
                         |INNER JOIN annotations a ON e.k = a.k""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW pose_mv PARTITIONED BY (dt) AS $definition")
      val unchanged = targetSql("SELECT dt, _ROW_ID FROM pose_mv WHERE dt = 3").head()

      sql("INSERT OVERWRITE TABLE annotations PARTITION (p = 4) SELECT * FROM VALUES (7, 20)")
      checkQueryRefresh("*", definition, Seq("events", "annotations"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(7, 1, 20), Row(7, 2, 20), Row(9, 3, 11)))
      checkAnswer(targetSql("SELECT dt, _ROW_ID FROM pose_mv WHERE dt = 3"), unchanged)
    }
  }

  test("refresh a partitioned projection of a Data Evolution source without a filter") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, v INT, p STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 10, 'a'), (2, 20, 'a'), (3, 30, 'keep')")
      val definition = "SELECT id, v, p AS dt FROM events"
      sql(s"CREATE MATERIALIZED VIEW pose_mv PARTITIONED BY (dt) AS $definition")
      val unchanged = targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id = 3").head()

      sql("UPDATE events SET p = 'b' WHERE id = 1")
      deleteWithDv(2)
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 10, "b"), Row(3, 30, "keep")))
      checkAnswer(targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id = 3"), unchanged)
    }
  }

  test("reject partition columns that are missing from the output or repeated") {
    withSQLConf("spark.sql.caseSensitive" -> "false") {
      withTable("events", "pose_mv") {
        sql("CREATE TABLE events (p INT)")
        val missing = intercept[IllegalArgumentException] {
          sql("CREATE MATERIALIZED VIEW pose_mv PARTITIONED BY (p) AS SELECT p AS dt FROM events")
        }
        assert(missing.getMessage.contains("Partition column 'p'"))
        val duplicate = intercept[IllegalArgumentException] {
          sql(
            "CREATE MATERIALIZED VIEW pose_mv PARTITIONED BY (dt, DT) AS SELECT p AS dt FROM events")
        }
        assert(duplicate.getMessage.contains("Duplicate partition columns"))
        assert(!spark.catalog.tableExists("pose_mv"))
      }
    }
  }
}
