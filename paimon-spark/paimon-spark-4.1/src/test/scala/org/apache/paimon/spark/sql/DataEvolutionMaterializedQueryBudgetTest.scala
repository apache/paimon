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

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row

class DataEvolutionMaterializedQueryBudgetTest extends DataEvolutionMaterializedQueryTestBase {

  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.driver.maxResultSize", "48k")

  private val wideKey =
    "concat_ws('', transform(sequence(1, 20000), n -> sha2(cast(n AS STRING), 256)))"

  test("evaluate wide distinct tuples without collecting them on the driver") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        name => sql(s"CREATE TABLE $name (k STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      insertEvents("('short')")
      sql("INSERT INTO annotations VALUES ('short')")
      val definition =
        "SELECT DISTINCT k FROM (SELECT k FROM events UNION ALL SELECT k FROM annotations)"
      createView(definition)
      val initial = targetSnapshot

      sql(s"INSERT INTO annotations SELECT $wideKey")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      val changed = targetSnapshot
      checkAnswer(sql("SELECT count(*), max(length(k)) FROM pose_mv"), Row(2L, 1280000))
      assert(changed.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkSourcePositions(changed, Seq("events", "annotations"))
    }
  }

  test("evaluate a wide compound maximum with Spark") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        name => sql(s"CREATE TABLE $name (value STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      sql(s"INSERT INTO events SELECT $wideKey")
      createView(
        "SELECT max(value) AS high FROM (SELECT value FROM events UNION ALL SELECT value FROM annotations)")
      val initial = targetSnapshot
      checkAnswer(sql("SELECT length(high) FROM pose_mv"), Row(1280000))
      sql("INSERT INTO annotations VALUES ('zzz')")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkAnswer(sql("SELECT high FROM pose_mv"), Row("zzz"))
      assert(targetSnapshot.id() == initial.id() + 1L)
      checkSourcePositions(targetSnapshot, Seq("events", "annotations"))
    }
  }

  test("retain stable target rows when a direct join has a coarse hot-key delta") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql("""INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), 1, CAST(id AS INT)
            |FROM range(512)""".stripMargin)
      sql("INSERT INTO annotations VALUES (11, 1), (12, 1)")
      val definition =
        "SELECT e.id AS lid, e.k, e.value, a.id AS aid FROM events e JOIN annotations a ON e.k = a.k"
      createView(definition)
      val initial = targetSnapshot

      sql("UPDATE events SET value = 101 WHERE id = 100")
      val updated = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 2L)
    }
  }

  test("rebuild when distributed deletion vectors exceed the driver budget") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        name => sql(s"CREATE TABLE $name (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      sql("INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT) FROM range(600000)")
      sql("INSERT INTO annotations VALUES (-1)")
      val definition = "SELECT id FROM events UNION ALL SELECT id FROM annotations"
      createView(definition)
      val initial = targetSnapshot

      sql("DELETE FROM events WHERE pmod(xxhash64(id), 2) = 0")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      val changed = targetSnapshot
      assert(changed.id() == initial.id() + 1L)
      assert(changed.commitKind() == org.apache.paimon.Snapshot.CommitKind.OVERWRITE)
      checkAnswer(
        sql("SELECT count(*), sum(id) FROM pose_mv"),
        sql(s"SELECT count(*), sum(id) FROM ($definition)").collect().toSeq)
      checkSourcePositions(changed, Seq("events", "annotations"))
    }
  }

  test("bound driver results from empty Spark partitions during window replay") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 7, 10), (2, 7, 20), (3, 90, 90)")
      val definition =
        "SELECT id, score, row_number() OVER (PARTITION BY g ORDER BY score) AS rn " +
          "FROM events"
      createView(definition)
      val initial = targetSnapshot
      deleteWithDv(1)

      withSQLConf(
        "spark.sql.shuffle.partitions" -> "500",
        "spark.sql.limit.initialNumPartitions" -> "500",
        "spark.sql.adaptive.enabled" -> "false") {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
      }
      val updated = targetSnapshot
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(definition).collect().toSeq)
      checkSourcePositions(updated, Seq("events"))
      assert(updated.id() == initial.id() + 1L)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
    }
  }
}
