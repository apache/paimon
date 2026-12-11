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

import org.apache.paimon.Snapshot
import org.apache.paimon.spark.SparkCatalog
import org.apache.paimon.utils.ExceptionUtils

import org.apache.spark.sql.Row
import org.apache.spark.sql.types.LongType

class DataEvolutionMaterializedIntermediateComposeTest
  extends DataEvolutionMaterializedQueryTestBase {

  private def snapshot(name: String): Snapshot = table(name).snapshotManager().latestSnapshot()

  private def checkPositions(stage: String, otherSources: String*): Unit = {
    checkSourcePositions(snapshot(stage), Seq("events"))
    checkSourcePositions(targetSnapshot, stage +: otherSources)
  }

  test("refill a global Top-K from each shard's committed candidates") {
    val stage = "pose_mv__mv_candidates"
    withTable("events", "pose_mv", stage) {
      sql(s"""CREATE TABLE events (id INT, shard INT, score INT)
             |PARTITIONED BY (shard) TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 1, 100), (2, 1, 90), (3, 1, 80)")
      insertEvents("(4, 2, 85), (5, 2, 70)")
      val source = table("events")
      val unrelated = deltaFiles(source, snapshot("events")).head.fileName()
      insertEvents("(6, 3, 45)")
      val definition =
        """WITH ranked AS (
          |  SELECT id, shard, score,
          |    ROW_NUMBER() OVER (PARTITION BY shard ORDER BY score DESC, id) AS rn
          |  FROM events
          |)
          |SELECT id, score FROM ranked WHERE rn <= 2 ORDER BY score DESC, id LIMIT 2""".stripMargin
      createView(definition)
      checkPositions(stage)
      checkAnswer(sql("SELECT COUNT(*) FROM " + stage), Row(5L))
      val initial = targetSnapshot

      insertEvents("(7, 3, 65)")
      withUnavailableDataFile(source, unrelated) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
      }
      checkPositions(stage)
      assert(targetSnapshot.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT COUNT(*) FROM " + stage), Row(6L))

      deleteWithDv(1)
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkPositions(stage)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(2), Row(4)))
      checkAnswer(sql(s"SELECT id FROM $stage WHERE id = 3"), Row(3))

      deleteWithDv(4)
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkPositions(stage)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(2), Row(3)))
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(definition))
    }
  }

  test("widen an intermediate sort column and resume after the consumer fails") {
    val stage = "pose_mv__mv_candidates"
    withTable("events", "pose_mv", stage) {
      sql(s"""CREATE TABLE events (id INT, shard INT, score INT NOT NULL)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 1, 20), (2, 1, 10), (3, 2, 1)")
      val definition =
        """WITH ranked AS (
          |  SELECT id, shard, score,
          |    ROW_NUMBER() OVER (PARTITION BY shard ORDER BY score DESC NULLS FIRST, id) AS rn
          |  FROM events
          |)
          |SELECT id FROM ranked WHERE rn <= 2 ORDER BY score DESC NULLS FIRST, id LIMIT 2""".stripMargin
      createView(definition)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1), Row(2)))
      val initialStage = snapshot(stage)
      val initialView = targetSnapshot
      val stageId = table(stage).uuid()

      sql("ALTER TABLE events ALTER COLUMN score TYPE BIGINT")
      insertEvents("(4, 2, 3000000000L)")
      sql(
        "ALTER TABLE pose_mv SET TBLPROPERTIES ('commit.callbacks'='example.AbsentCommitCallback')")
      val error = intercept[Exception](sql("REFRESH MATERIALIZED VIEW pose_mv"))
      assert(ExceptionUtils.findThrowable(error, classOf[ClassNotFoundException]).isPresent)
      val published = snapshot(stage)
      assert(table(stage).uuid() == stageId)
      assert(sql(s"SELECT score FROM $stage").schema("score").dataType == LongType)
      assert(published.nextRowId() == initialStage.nextRowId().longValue() + 1L)
      assert(targetSnapshot.id() == initialView.id())

      sql("ALTER TABLE pose_mv UNSET TBLPROPERTIES ('commit.callbacks')")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkPositions(stage)
      assert(snapshot(stage).id() == published.id())
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(4), Row(1)))

      sql("ALTER TABLE events ALTER COLUMN score DROP NOT NULL")
      insertEvents("(5, 2, NULL)")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      assert(table(stage).uuid() == stageId)
      assert(sql(s"SELECT score FROM $stage").schema("score").nullable)
      checkPositions(stage)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(5), Row(4)))
    }
  }

  test("roll up groups that cross a threshold into grouped and scalar counts") {
    val stage = "pose_mv__mv_groups"
    val scalarStage = "engaged_mv__mv_groups"
    withTable("events", "pose_mv", stage, "engaged_mv", scalarStage) {
      sql(s"CREATE TABLE events (id INT, g INT, member INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 1, 10), (2, 1, 10), (3, 1, 20), (4, 2, 30), (5, 2, 30)")
      val definition =
        """SELECT g, COUNT(*) AS active FROM
          |  (SELECT g, member, COUNT(*) AS visits FROM events GROUP BY g, member) counts
          |WHERE visits >= 2 GROUP BY g""".stripMargin
      createView(definition)
      sql("""CREATE MATERIALIZED VIEW engaged_mv AS SELECT COUNT(*) AS active FROM
            |  (SELECT member, COUNT(*) AS visits FROM events GROUP BY member) counts
            |WHERE visits >= 2""".stripMargin)
      val source = table("events")
      val history = deltaFiles(source, snapshot("events")).head.fileName()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 2").head()

      def refresh(): Unit = {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        sql("REFRESH MATERIALIZED VIEW engaged_mv")
        checkPositions(stage)
        checkSourcePositions(snapshot(scalarStage), Seq("events"))
        checkSourcePositions(snapshot("engaged_mv"), Seq(scalarStage))
      }

      insertEvents("(6, 1, 20)")
      withUnavailableDataFile(source, history) {
        refresh()
      }
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 2L), Row(2, 1L)))
      checkAnswer(sql("SELECT * FROM engaged_mv"), Row(3L))
      deleteWithDv(1)
      refresh()
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(definition))
      checkAnswer(sql("SELECT * FROM engaged_mv"), Row(2L))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 2"), stable)
    }
  }

  test("prune an unused ANSI aggregate before writing the intermediate") {
    val stage = "pose_mv__mv_groups"
    withTable("events", "pose_mv", stage) {
      withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
        sql(s"CREATE TABLE events (g INT, raw STRING) TBLPROPERTIES ($dataEvolutionOptions)")
        insertEvents("(1, 'bad')")
        val definition =
          """WITH totals AS (
            |  SELECT g, COUNT(*) AS n, MAX(CAST(raw AS INT)) AS unused FROM events GROUP BY g
            |)
            |SELECT g, COUNT(n) AS total FROM totals GROUP BY g""".stripMargin
        createView(definition)
        checkPositions(stage)
        checkAnswer(sql(s"SELECT * FROM $stage"), Row(1, 1L))

        insertEvents("(2, 'still_bad')")
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        checkPositions(stage)
        checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 1L), Row(2, 1L)))
      }
    }
  }

  test("keep the grouped counts required to retract a sum after pruning") {
    val stage = "pose_mv__mv_groups"
    withTable("events", "pose_mv", stage) {
      sql(s"CREATE TABLE events (id INT, g INT, v INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 1, 10)")
      val source = table("events")
      val untouchedFile = deltaFiles(source, snapshot("events")).head.fileName()
      insertEvents("(2, 1, 20), (3, 2, 7)")
      val definition =
        """WITH totals AS (
          |  SELECT g, COUNT(*) AS n, COUNT(v) AS present, SUM(v) AS total,
          |         COUNT(v) FILTER (WHERE id > 0) AS unused FROM events GROUP BY g
          |)
          |SELECT g, MAX(total) AS max_total FROM totals GROUP BY g""".stripMargin
      createView(definition)
      checkPositions(stage)
      val fields = Seq("g", "n", "present", "total")
      assert(sql(s"SELECT * FROM $stage").schema.fieldNames.toSeq == fields)

      deleteWithDv(2)
      withUnavailableDataFile(source, untouchedFile) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
      }
      checkPositions(stage)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 10L), Row(2, 7L)))

      sql("ALTER TABLE events ALTER COLUMN v TYPE BIGINT")
      insertEvents("(4, 1, 3000000000L)")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkPositions(stage)
      assert(sql(s"SELECT * FROM $stage").schema.fieldNames.toSeq == fields)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 3000000010L), Row(2, 7L)))
    }
  }

  test("keep the grouped output stable when a cast in a pruned count becomes unnecessary") {
    val stage = "pose_mv__mv_groups"
    withTable("events", "pose_mv", stage) {
      sql(s"CREATE TABLE events (g INT, v INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 10)")
      val definition =
        """WITH totals AS (
          |  SELECT g, COUNT(v) AS n, COUNT(v > 0L) AS unused FROM events GROUP BY g
          |)
          |SELECT g, MAX(n) AS max_count FROM totals GROUP BY g""".stripMargin
      createView(definition)
      checkPositions(stage)
      assert(sql(s"SELECT * FROM $stage").schema.fieldNames.toSeq == Seq("g", "n"))

      sql("ALTER TABLE events ALTER COLUMN v TYPE BIGINT")
      insertEvents("(1, 3000000000L)")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkPositions(stage)
      assert(sql(s"SELECT * FROM $stage").schema.fieldNames.toSeq == Seq("g", "n"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(1, 2L))
    }
  }

  test("keep a grouping-key filter that protects a used ANSI aggregate") {
    val stage = "pose_mv__mv_groups"
    withTable("events", "pose_mv", stage) {
      withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
        sql(s"CREATE TABLE events (g INT, raw STRING) TBLPROPERTIES ($dataEvolutionOptions)")
        insertEvents("(1, '10')")
        val definition =
          """WITH totals AS (SELECT g, MAX(CAST(raw AS INT)) AS n FROM events GROUP BY g)
            |SELECT g, MAX(n) AS total FROM totals WHERE g = 1 GROUP BY g""".stripMargin
        createView(definition)
        checkSourcePositions(targetSnapshot, Seq("events"))

        insertEvents("(2, 'bad')")
        checkQueryRefresh("*", definition, Seq("events"))
        checkAnswer(sql("SELECT * FROM pose_mv"), Row(1, 10))
      }
    }
  }

  test("apply a grouping-key filter before summing rows in the intermediate") {
    val stage = "pose_mv__mv_groups"
    withTable("events", "pose_mv", stage) {
      withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
        sql(s"CREATE TABLE events (g INT, value BIGINT) TBLPROPERTIES ($dataEvolutionOptions)")
        insertEvents("(1, 2L)")
        val definition =
          """WITH totals AS (SELECT g, SUM(value) AS n FROM events GROUP BY g)
            |SELECT g, MAX(n) AS total FROM totals WHERE g = 1 GROUP BY g""".stripMargin
        createView(definition)
        checkPositions(stage)

        insertEvents(s"(2, ${Long.MaxValue}L), (2, 1L), (1, 3L)")
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        checkPositions(stage)
        checkAnswer(sql(s"SELECT * FROM $stage"), Row(1, 5L))
        checkAnswer(sql("SELECT * FROM pose_mv"), Row(1, 5L))
      }
    }
  }

  test("keep a direct refresh after widening makes the intermediate eligible") {
    val stage = "pose_mv__mv_groups"
    withTable("events", "pose_mv", stage) {
      sql(s"CREATE TABLE events (g INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 1)")
      val definition =
        """WITH totals AS (
          |  SELECT g, COUNT(*) FILTER (WHERE score > 0L) AS n FROM events GROUP BY g
          |)
          |SELECT g, MAX(n) AS total FROM totals GROUP BY g""".stripMargin
      createView(definition)
      checkSourcePositions(targetSnapshot, Seq("events"))

      sql("ALTER TABLE events ALTER COLUMN score TYPE BIGINT")
      insertEvents("(1, 3000000000L)")
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(1, 2L))
      assert(!paimonCatalog.listTables(dbName0).contains(stage))
    }
  }

  test("reuse preaggregated results through rollups and pivots") {
    val stage = "pose_mv__mv_groups"
    val pivotStage = "pivot_mv__mv_groups"
    withTable("events", "pose_mv", stage, "pivot_mv", pivotStage) {
      sql(
        s"CREATE TABLE events (id INT, g INT, day_id INT, member INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents(
        "(1, 1, 1, 10), (2, 1, 1, 10), (3, 1, 2, 20), (4, 2, 2, 30), (5, 2, 2, 30), " +
          "(6, NULL, 1, 40), (7, NULL, 1, 40)")
      val counts =
        """WITH member_counts AS (
          |  SELECT g, day_id, member, COUNT(*) AS n FROM events GROUP BY g, day_id, member
          |)""".stripMargin
      val rollup = s"""$counts SELECT g, GROUPING(g) AS level, COUNT(*) AS n
                      |FROM member_counts WHERE n >= 2 GROUP BY ROLLUP(g)""".stripMargin
      val pivot = s"""$counts SELECT g, d1, d2 FROM
                     |  (SELECT g, day_id FROM member_counts WHERE n >= 2) eligible
                     |PIVOT (COUNT(*) FOR day_id IN (1 AS d1, 2 AS d2))""".stripMargin
      createView(rollup)
      sql(s"CREATE MATERIALIZED VIEW pivot_mv AS $pivot")

      def refresh(): Unit = {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        sql("REFRESH MATERIALIZED VIEW pivot_mv")
        checkPositions(stage)
        checkSourcePositions(snapshot(pivotStage), Seq("events"))
        checkSourcePositions(snapshot("pivot_mv"), Seq(pivotStage))
        checkAnswer(sql("SELECT * FROM pose_mv"), sql(rollup))
        checkAnswer(sql("SELECT * FROM pivot_mv"), sql(pivot))
      }

      insertEvents("(8, 1, 2, 20)")
      refresh()
      checkAnswer(sql("SELECT n FROM pose_mv WHERE level = 1"), Row(4L))
      checkAnswer(sql("SELECT d1, d2 FROM pivot_mv WHERE g = 1"), Row(1L, 1L))
      deleteWithDv(1)
      refresh()
      checkAnswer(sql("SELECT n FROM pose_mv WHERE level = 1"), Row(3L))
      checkAnswer(sql("SELECT d1, d2 FROM pivot_mv WHERE g = 1"), Row(null, 1L))
    }
  }

  test("retract a window-filtered row when its predecessor changes") {
    val stage = "pose_mv__mv_window"
    withTable("events", "pose_mv", stage) {
      sql(s"CREATE TABLE events (id INT, g INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 1, 5), (2, 1, 12), (3, 1, 13), (4, 2, 1), (5, 2, 12)")
      val definition =
        """WITH comparisons AS (
          |  SELECT id, g, score, LAG(score) OVER (PARTITION BY g ORDER BY id) AS previous
          |  FROM events
          |)
          |SELECT g, COUNT(*) AS alerts FROM comparisons
          |WHERE score > previous + 5 GROUP BY g""".stripMargin
      createView(definition)
      checkPositions(stage)
      checkAnswer(sql(s"SELECT id FROM $stage"), Seq(Row(2), Row(5)))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 2").head()

      sql("UPDATE events SET score = 10 WHERE id = 1")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkPositions(stage)
      checkAnswer(sql(s"SELECT id FROM $stage"), Row(5))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(2, 1L))

      insertEvents("(6, 1, 20)")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkPositions(stage)
      checkAnswer(sql(s"SELECT id FROM $stage"), Seq(Row(5), Row(6)))
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(definition))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 2"), stable)
    }
  }

  test("refresh rolling windows from new group values") {
    val stage = "pose_mv__mv_groups"
    withTable("events", "pose_mv", stage) {
      sql(s"CREATE TABLE events (id INT, g INT, day_id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 1, 1), (2, 1, 2), (3, 1, 3), (4, 2, 1)")
      val definition =
        """SELECT g, day_id, n,
          |  SUM(n) OVER (PARTITION BY g ORDER BY day_id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
          |    AS rolling_count
          |FROM (SELECT g, day_id, COUNT(*) AS n FROM events GROUP BY g, day_id) counts""".stripMargin
      createView(definition)
      checkPositions(stage)
      val stable =
        targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 2 OR day_id = 3").collect().toSeq
      val history = deltaFiles(table("events"), snapshot("events")).head.fileName()

      insertEvents("(5, 1, 1)")
      withUnavailableDataFile(table("events"), history) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
      }
      checkPositions(stage)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(1, 1, 2L, 2L), Row(1, 2, 1L, 3L), Row(1, 3, 1L, 2L), Row(2, 1, 1L, 1L)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 2 OR day_id = 3"), stable)
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(definition))
    }
  }

  test("refresh finite global frames from changed daily groups") {
    val stage = "pose_mv__mv_groups"
    withTable("events", "pose_mv", stage) {
      sql(s"CREATE TABLE events (id INT, day_id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 1), (2, 3), (3, 5)")
      val definition =
        """SELECT day_id, COUNT(n) OVER (ORDER BY day_id
          |  RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS nearby
          |FROM (SELECT day_id, COUNT(*) AS n FROM events GROUP BY day_id) counts""".stripMargin
      createView(definition)
      checkPositions(stage)
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE day_id = 5").head()
      insertEvents("(4, 2)")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkPositions(stage)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 2L), Row(2, 3L), Row(3, 2L), Row(5, 1L)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE day_id = 5"), stable)
    }
  }

  test("join the latest rows to dimension changes and preserve a rebuilt intermediate") {
    val stage = "pose_mv__mv_latest"
    withTable("events", "dimensions", "pose_mv", stage) {
      sql(
        s"CREATE TABLE events (id INT, member INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE dimensions (member INT, label STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 10, 15), (2, 10, 20), (3, 20, 30)")
      sql("INSERT INTO dimensions VALUES (10, 'a'), (20, 'b')")
      val definition =
        """WITH ranked AS (
          |  SELECT *, ROW_NUMBER() OVER (PARTITION BY member ORDER BY id DESC) AS rn
          |  FROM events
          |), latest AS (SELECT * FROM ranked WHERE rn = 1)
          |SELECT p.member, p.score, d.label FROM latest p JOIN dimensions d ON p.member = d.member""".stripMargin
      createView(definition)
      checkPositions(stage, "dimensions")
      val initial = snapshot(stage)
      val history = deltaFiles(table("events"), snapshot("events")).head.fileName()
      sql("UPDATE dimensions SET label = 'c' WHERE member = 10")
      withUnavailableDataFile(table("events"), history) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
      }
      checkPositions(stage, "dimensions")
      assert(snapshot(stage).id() == initial.id())
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(10, 20, "c"), Row(20, 30, "b")))

      val previous = targetSnapshot
      sql("ALTER TABLE events ADD COLUMNS (unused INT)")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      assert(snapshot(stage).id() == initial.id())
      assert(targetSnapshot.id() == previous.id())

      sql("UPDATE events SET unused = 1 WHERE id = 1")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkPositions(stage, "dimensions")
      assert(snapshot(stage).id() == initial.id() + 1L)
      assert(snapshot(stage).nextRowId() == initial.nextRowId())
      assert(targetSnapshot.nextRowId() == previous.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(definition))
    }
  }

  test("keep a partition filter with a guarded latest-row projection") {
    val stage = "pose_mv__mv_latest"
    withTable("events", "dimensions", "pose_mv", stage) {
      withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
        sql(
          s"CREATE TABLE events (id INT, g INT, raw STRING) TBLPROPERTIES ($dataEvolutionOptions)")
        sql(s"CREATE TABLE dimensions (g INT) TBLPROPERTIES ($dataEvolutionOptions)")
        insertEvents("(1, 1, '10')")
        sql("INSERT INTO dimensions VALUES (1), (2)")
        val definition =
          """WITH ranked AS (
            |  SELECT *, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id DESC) AS rn FROM events
            |), latest AS (SELECT g, CAST(raw AS INT) AS v FROM ranked WHERE rn = 1)
            |SELECT p.g, p.v FROM latest p JOIN dimensions d ON p.g = d.g WHERE p.g = 1""".stripMargin
        createView(definition)
        checkPositions(stage, "dimensions")

        insertEvents("(2, 2, 'bad')")
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        checkPositions(stage, "dimensions")
        checkAnswer(sql("SELECT * FROM pose_mv"), Row(1, 10))
      }
    }
  }

  Seq("LEFT SEMI" -> Seq(Row(2)), "LEFT ANTI" -> Seq(Row(1), Row(3))).foreach {
    case (join, expected) =>
      test(s"refresh a $join join when grouped membership crosses its threshold") {
        val stage = "pose_mv__mv_groups"
        withTable("events", "dimensions", "pose_mv", stage) {
          sql(s"CREATE TABLE events (id INT, member INT) TBLPROPERTIES ($dataEvolutionOptions)")
          sql(s"CREATE TABLE dimensions (member INT) TBLPROPERTIES ($dataEvolutionOptions)")
          insertEvents("(101, 1), (102, 1), (103, 2)")
          sql("INSERT INTO dimensions VALUES (1), (2), (3)")
          val definition =
            s"""WITH counts AS (SELECT member, COUNT(*) AS n FROM events GROUP BY member),
               |     eligible AS (SELECT member FROM counts WHERE n >= 2)
               |SELECT d.member FROM dimensions d $join JOIN eligible e ON d.member = e.member
               |""".stripMargin
          createView(definition)
          checkPositions(stage, "dimensions")
          insertEvents("(104, 2)")
          deleteWithDv(101)
          sql("REFRESH MATERIALIZED VIEW pose_mv")
          checkPositions(stage, "dimensions")
          checkAnswer(sql("SELECT * FROM pose_mv"), expected)
          checkAnswer(sql("SELECT * FROM pose_mv"), sql(definition))
        }
      }
  }

  test("summarize bounded per-key histories from committed candidates") {
    val stage = "pose_mv__mv_candidates"
    withTable("events", "pose_mv", stage) {
      sql(s"CREATE TABLE events (id INT, g INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 1, 40), (2, 1, 20), (3, 1, 30), (4, 2, 60)")
      val definition =
        """WITH ranked AS (
          |  SELECT g, score, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id DESC) AS rn
          |  FROM events
          |)
          |SELECT g, SUM(score) AS recent FROM ranked WHERE rn <= 2 GROUP BY g""".stripMargin
      createView(definition)
      checkPositions(stage)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 50L), Row(2, 60L)))
      insertEvents("(5, 1, 10)")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkPositions(stage)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 40L), Row(2, 60L)))
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(definition))
    }
  }

  test("refresh a second ordered limit over a differently ordered prefix") {
    val stage = "pose_mv__mv_topk"
    withTable("events", "pose_mv", stage) {
      sql(s"CREATE TABLE events (id INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 100), (2, 20), (3, 30), (4, 10)")
      val definition =
        """WITH recent AS (SELECT id, score FROM events ORDER BY id DESC LIMIT 3)
          |SELECT id, score FROM recent ORDER BY score DESC, id LIMIT 2""".stripMargin
      createView(definition)
      checkPositions(stage)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(2), Row(3)))
      insertEvents("(5, 25)")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkPositions(stage)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(3), Row(5)))
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(definition))
    }
  }

  test("enrich an ordered limit without moving the join inside the prefix") {
    val stage = "pose_mv__mv_topk"
    withTable("events", "dimensions", "pose_mv", stage) {
      sql(s"CREATE TABLE events (id INT, g INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE dimensions (g INT, label STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 1, 30), (2, 2, 25), (3, 1, 20), (4, 2, 10)")
      sql("INSERT INTO dimensions VALUES (1, 'a'), (2, 'b')")
      val definition =
        """WITH leaders AS (SELECT * FROM events ORDER BY score DESC, id LIMIT 2)
          |SELECT p.id, d.label FROM leaders p JOIN dimensions d ON p.g = d.g""".stripMargin
      createView(definition)
      checkPositions(stage, "dimensions")
      val stageId = table(stage).uuid()
      assert(sql(s"SELECT * FROM $stage").schema.fieldNames.toSeq == Seq("id", "g"))
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(definition))

      deleteWithDv(1)
      sql("UPDATE dimensions SET label = 'changed' WHERE g = 1")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkPositions(stage, "dimensions")
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(2, "b"), Row(3, "changed")))
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(definition))

      sql("ALTER TABLE events ADD COLUMNS (unused ARRAY<INT>)")
      insertEvents("(5, 1, 40, array(42))")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkPositions(stage, "dimensions")
      assert(table(stage).uuid() == stageId)
      assert(sql(s"SELECT * FROM $stage").schema.fieldNames.toSeq == Seq("id", "g"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(5, "changed"), Row(2, "b")))
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(definition))
    }
  }

  test("refresh an ordered prefix directly when it must output an array") {
    val stage = "pose_mv__mv_topk"
    withTable("events", "dimensions", "pose_mv", stage) {
      sql(s"""CREATE TABLE events (id INT, g INT, payload ARRAY<INT>)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      sql(s"CREATE TABLE dimensions (g INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 1, array(10)), (2, 1, array(20))")
      sql("INSERT INTO dimensions VALUES (1)")
      val definition =
        """WITH leaders AS (SELECT * FROM events ORDER BY id DESC LIMIT 1)
          |SELECT p.id, p.payload FROM leaders p JOIN dimensions d ON p.g = d.g""".stripMargin
      createView(definition)
      checkSourcePositions(targetSnapshot, Seq("events", "dimensions"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(2, Seq(20)))

      insertEvents("(3, 1, array(30))")
      checkQueryRefresh("*", definition, Seq("events", "dimensions"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(3, Seq(30)))
      assert(!paimonCatalog.listTables(dbName0).contains(stage))
    }
  }

  test("reject an ordered prefix when its intermediate and peer share a name") {
    val stage = "pose_mv__mv_topk"
    withTempDir {
      warehouse =>
        withSparkSQLConf(
          "spark.sql.catalog.other" -> classOf[SparkCatalog].getName,
          "spark.sql.catalog.other.warehouse" -> warehouse.getCanonicalPath) {
          sql(s"CREATE DATABASE other.$dbName0")
          val peer = s"other.$dbName0.$stage"
          withTable("events", "pose_mv", stage, peer) {
            sql(s"CREATE TABLE events (id INT, g INT) TBLPROPERTIES ($dataEvolutionOptions)")
            sql(s"CREATE TABLE $peer (g INT, label STRING) TBLPROPERTIES ($dataEvolutionOptions)")
            sql(s"INSERT INTO $peer VALUES (1, 'a')")
            val definition =
              s"""WITH leaders AS (SELECT * FROM events ORDER BY id DESC LIMIT 2)
                 |SELECT p.id, d.label FROM leaders p JOIN $peer d ON p.g = d.g""".stripMargin
            val error = intercept[IllegalArgumentException](createView(definition))
            assert(
              error.getMessage.contains(s"Duplicate materialized view input table name '$stage'"))
            val names = paimonCatalog.listTables(dbName0)
            assert(!names.contains("pose_mv"))
            assert(!names.contains(stage))
            checkAnswer(sql(s"SELECT * FROM $peer"), Row(1, "a"))
          }
        }
    }
  }

  test("refresh a self join over an ordered prefix from one source") {
    val stage = "pose_mv__mv_topk"
    withTable("events", "pose_mv", stage) {
      sql(s"CREATE TABLE events (id INT, g INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 1, 20), (2, 1, 10), (3, 2, 40)")
      val definition =
        """WITH leaders AS (SELECT id, g FROM events ORDER BY score DESC, id LIMIT 2)
          |SELECT p.id AS leader, e.id FROM leaders p JOIN events e ON p.g = e.g""".stripMargin
      createView(definition)
      checkSourcePositions(targetSnapshot, Seq("events"))

      insertEvents("(4, 2, 50)")
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(3, 3), Row(3, 4), Row(4, 3), Row(4, 4)))
      assert(!paimonCatalog.listTables(dbName0).contains(stage))
    }
  }
}
