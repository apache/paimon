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

import org.apache.paimon.spark.SparkMaterializedRowChanges
import org.apache.paimon.utils.ByteArrayKey

import org.apache.spark.{SparkConf, TaskContext}
import org.apache.spark.sql.Row

import scala.collection.JavaConverters._

class DataEvolutionMaterializedQueryBudgetTest extends DataEvolutionMaterializedQueryTestBase {

  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.driver.maxResultSize", "48k")

  test("summarize empty deletion partitions in parallel") {
    val tasks = spark.sparkContext.collectionAccumulator[Int]
    val deleted = spark.sparkContext.parallelize(0 until 8, 8).mapPartitions {
      _ =>
        tasks.add(TaskContext.getPartitionId())
        Iterator.empty[(ByteArrayKey, Long)]
    }
    assert(SparkMaterializedRowChanges.summarizeDeletes(deleted, 20 * 1024).isEmpty)
    assert(tasks.value.asScala.toSet == (0 until 8).toSet)
  }

  test("skip an unchanged NULL-blocked NOT IN when checking DISTINCT copies") {
    withTable("events", "annotations", "fallback", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (k STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE fallback (id INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 'candidate')")
      sql("INSERT INTO annotations VALUES (NULL)")
      val right = table("annotations")
      val nullFile = deltaFiles(right, right.latestSnapshot().get()).head.fileName()
      sql("INSERT INTO fallback SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 10), (2, 20)")
      val definition =
        """SELECT DISTINCT id FROM (
          |  SELECT id FROM events WHERE k NOT IN (SELECT k FROM annotations)
          |  UNION ALL SELECT id FROM fallback WHERE score > 0
          |) combined""".stripMargin
      createView(definition)
      val sources = Seq("events", "annotations", "fallback")
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 2").head()

      sql("""INSERT INTO annotations
            |SELECT sha2(CAST(id AS STRING), 256) FROM range(16000)""".stripMargin)
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      val wide = targetSnapshot
      checkSourcePositions(wide, sources)

      // The changed rows still contribute the same DISTINCT key.
      sql("UPDATE fallback SET score = 21 WHERE id = 2")
      val unchanged = withUnavailableDataFile(right, nullFile) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        targetSnapshot
      }
      assert(unchanged.id() == wide.id() + 1L)
      assert(unchanged.nextRowId() == wide.nextRowId())
      checkSourcePositions(unchanged, sources)

      // A removed key needs a survivor check, with only the other UNION branch changed.
      deleteWithDv(1, "fallback")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      val refreshed = targetSnapshot
      assert(refreshed.id() == unchanged.id() + 1L)
      assert(refreshed.nextRowId() == unchanged.nextRowId())
      checkSourcePositions(refreshed, sources)
      checkAnswer(sql("SELECT id FROM pose_mv"), Row(2))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 2"), stable)
    }
  }

  for (duplicates <- Seq(false, true)) {
    test(s"rebuild for oversized deletion vectors with duplicates=$duplicates") {
      withTable("events", "annotations", "pose_mv") {
        Seq("events", "annotations").foreach {
          name => sql(s"CREATE TABLE $name (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
        }
        sql("INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT) FROM range(600000)")
        sql("INSERT INTO annotations VALUES (-1)")
        val removed = "pmod(xxhash64(id), 2) = 0"
        val projection = if (duplicates) s"IF($removed, 0, 1) AS id" else "id"
        val definition = s"SELECT $projection FROM events UNION ALL SELECT id FROM annotations"
        createView(definition)
        val initial = targetSnapshot

        sql(s"DELETE FROM events WHERE $removed")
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
  }

}
