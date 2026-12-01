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
import org.apache.paimon.table.source.DataSplit
import org.apache.paimon.types.DataTypes

import org.apache.spark.sql.Row

import scala.collection.JavaConverters._

class DataEvolutionMaterializedSetAndExpansionTest extends DataEvolutionMaterializedQueryTestBase {

  test("refresh a UNION ALL with a non-equality inner join") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, weight INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT score AS value FROM events WHERE k >= 80
          |UNION ALL
          |SELECT e.score + a.weight AS value FROM events e JOIN annotations a ON e.k < a.k""".stripMargin
      createView(definition)
      insertEvents("(1, 1, 10), (2, 2, 5), (3, 80, 999)")
      sql("INSERT INTO annotations VALUES (11, 2, 5), (12, 3, 10)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE value = 999").head()
      sql("UPDATE events SET score = 20 WHERE id = 1")
      sql("UPDATE annotations SET weight = 11 WHERE id = 12")
      val both = refresh()
      assert(both.nextRowId() == initial.nextRowId().longValue() + 3L)

      sql("UPDATE annotations SET weight = 6 WHERE id = 11")
      val secondBranch = refresh()
      assert(secondBranch.nextRowId() == both.nextRowId().longValue() + 1L)
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE value = 999"), stable)

      sql("UPDATE events SET score = 26 WHERE id = 3")
      val duplicate = refresh()
      checkAnswer(sql("SELECT value FROM pose_mv WHERE value = 26"), Seq(Row(26), Row(26)))
      deleteWithDv(3)
      assert(refresh().nextRowId() == duplicate.nextRowId())
      checkAnswer(sql("SELECT value FROM pose_mv WHERE value = 26"), Row(26))
    }
  }

  Seq(false, true).foreach {
    bitmap64 =>
      test(s"refresh large projected deletions with bitmap64=$bitmap64") {
        withTable("events", "annotations", "pose_mv") {
          val layout = "id INT, p INT, q INT, k INT, value INT, enabled BOOLEAN"
          Seq("events", "annotations").foreach {
            name => sql(s"CREATE TABLE $name ($layout) TBLPROPERTIES ($dataEvolutionOptions)")
          }
          val projection = "k, array(value, CAST(NULL AS INT)) AS readings, p, q"
          val definition = s"SELECT $projection FROM events WHERE enabled " +
            s"UNION ALL SELECT $projection FROM annotations WHERE enabled"
          sql(s"CREATE MATERIALIZED VIEW pose_mv PARTITIONED BY (q, p) AS $definition")
          sql(s"ALTER TABLE pose_mv SET TBLPROPERTIES ('deletion-vectors.bitmap64' = '$bitmap64')")
          val input = "CAST(id AS INT), IF(id % 2 = 0, CAST(NULL AS INT), 1), " +
            "IF(id % 2 = 0, 7, 8), CAST(id % 270 AS INT), " +
            "IF(id % 5 = 0, CAST(NULL AS INT), CAST(id % 270 AS INT)), true"
          sql(s"INSERT INTO events SELECT $input FROM range(540)")
          sql(s"INSERT INTO annotations SELECT $input FROM range(270)")
          insertEvents(
            "(996, NULL, 8, 996, 99, true), (997, 1, 7, 997, NULL, true), " +
              "(998, NULL, 7, 998, 99, true), (999, 1, 8, 999, NULL, true)")

          def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

          val initial = refresh()
          val stable = targetSql("SELECT k, _ROW_ID FROM pose_mv WHERE k >= 996").collect().toSeq
          deleteWithDv(269)
          val small = refresh()
          assert(small.nextRowId() == initial.nextRowId())
          assert(small.indexManifest() != initial.indexManifest())

          sql("UPDATE events SET enabled = false WHERE id < 540")
          val deleted = refresh()
          assert(deleted.nextRowId() == small.nextRowId())
          assert(deleted.indexManifest() != small.indexManifest())
          checkAnswer(
            sql("SELECT count(*), count(DISTINCT k) FROM pose_mv WHERE k < 270"),
            Row(270L, 270L))
          checkAnswer(targetSql("SELECT k, _ROW_ID FROM pose_mv WHERE k >= 996"), stable)

          sql("UPDATE annotations SET value = coalesce(value, 0) + 1000 WHERE id < 270")
          val replaced = refresh()
          assert(replaced.nextRowId() == deleted.nextRowId().longValue() + 270L)
          assert(replaced.indexManifest() != deleted.indexManifest())
          checkAnswer(targetSql("SELECT k, _ROW_ID FROM pose_mv WHERE k >= 996"), stable)
          assert(refresh().id() == replaced.id())
        }
      }
  }

  test("refresh a plain projection partitioned by a selected alias") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, p INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 1, 10), (2, 2, 20), (3, 3, 30)")
      val definition = "SELECT p AS part, value FROM events"
      sql(s"CREATE MATERIALIZED VIEW pose_mv PARTITIONED BY (part) AS $definition")
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      assert(table("pose_mv").partitionKeys().asScala.toSeq == Seq("part"))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE part = 3").head()
      sql("UPDATE events SET p = NULL, value = 15 WHERE id = 1")
      deleteWithDv(2)
      val changed = checkQueryRefresh("*", definition, Seq("events"))
      assert(changed.id() == initial.id() + 1L)
      assert(changed.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE part = 3"), stable)
    }
  }

  test("refresh projected deletions spanning more than 256 target partitions") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (p INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT p, max(value) AS high FROM events GROUP BY p"
      sql(s"CREATE MATERIALIZED VIEW pose_mv PARTITIONED BY (p) AS $definition")
      sql("ALTER TABLE pose_mv SET TBLPROPERTIES ('write-max-writers-to-spill' = '1')")
      sql("INSERT INTO events SELECT CAST(id AS INT), 10 FROM range(257)")
      insertEvents("(999, 20)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE p = 999").head()
      sql("UPDATE events SET value = 11 WHERE p < 257")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 257L)
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE p = 999"), stable)
    }
  }

  Seq(
    "SELECT id, explode_outer(items) AS value FROM events",
    "SELECT id, value FROM events LATERAL VIEW OUTER explode(items) e AS value").foreach {
    definition =>
      val syntax =
        if (definition.contains("LATERAL VIEW")) "LATERAL VIEW OUTER" else "explode_outer"
      test(s"incrementally refresh rows produced by $syntax") {
        withTable("events", "pose_mv") {
          sql(
            s"CREATE TABLE events (id INT, items ARRAY<INT>) TBLPROPERTIES ($dataEvolutionOptions)")
          createView(definition)
          insertEvents("(1, array(1, 1, 2)), (2, CAST(array() AS ARRAY<INT>)), (3, NULL)")
          insertEvents("(4, array(99))")

          def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

          val initial = refresh()
          val stable = targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE value = 2 OR id <> 1")
            .collect()
            .toSeq
          sql("UPDATE events SET items = array(2, 3) WHERE id = 1")
          val changed = refresh()
          assert(changed.nextRowId() == initial.nextRowId().longValue() + 1L)
          checkAnswer(
            targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE value = 2 OR id <> 1"),
            stable)

          deleteWithDv(1)
          assert(refresh().nextRowId() == changed.nextRowId())
          checkAnswer(
            sql("SELECT id, value FROM pose_mv"),
            Seq(Row(2, null), Row(3, null), Row(4, 99)))
        }
      }
  }

  Seq("variant_explode", "variant_explode_outer").foreach {
    function =>
      test(s"incrementally refresh rows produced by LATERAL $function") {
        withTable("events", "pose_mv") {
          sql(
            s"CREATE TABLE events (id INT, payload VARIANT) TBLPROPERTIES ($dataEvolutionOptions)")
          val lateral = if (function == "variant_explode") {
            s", LATERAL $function(e.payload) AS x"
          } else {
            s"INNER JOIN LATERAL $function(e.payload) AS x(position, key, value) ON TRUE"
          }
          val select = "SELECT e.id, x.key AS metric, CAST(x.value AS INT) AS reading FROM events e"
          val definition = s"$select $lateral"
          // Spark's regular lateral rewrite requires no join condition for a VARIANT input.
          val expected = s"$select, LATERAL $function(e.payload) AS x"
          createView(definition)
          insertEvents("""(1, parse_json('{"temperature":10,"load":20}')),
                         |(2, parse_json('[]')), (3, NULL), (4, parse_json('[99]'))""".stripMargin)

          def refresh(): Snapshot = checkQueryRefresh("*", expected, Seq("events"))
          def stableRows =
            targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id >= 3 OR metric = 'temperature'")

          val initial = refresh()
          if (function == "variant_explode_outer") {
            checkAnswer(
              sql("SELECT * FROM pose_mv WHERE id IN (2, 3)"),
              Seq(Row(2, null, null), Row(3, null, null)))
          } else {
            checkAnswer(sql("SELECT * FROM pose_mv WHERE id IN (2, 3)"), Seq.empty[Row])
          }
          val stable = stableRows.collect().toSeq
          sql(
            """UPDATE events SET payload = parse_json('{"temperature":10,"rpm":21}') WHERE id = 1""")
          val changed = refresh()
          assert(changed.nextRowId() == initial.nextRowId().longValue() + 1L)
          checkAnswer(stableRows, stable)

          sql("UPDATE events SET payload = parse_json('[30,30]') WHERE id = 2")
          val expanded = refresh()
          assert(expanded.nextRowId() == changed.nextRowId().longValue() + 2L)
          checkAnswer(sql("SELECT * FROM pose_mv WHERE id = 2"), Seq.fill(2)(Row(2, null, 30)))
          deleteWithDv(1)
          assert(refresh().nextRowId() == expanded.nextRowId())
          checkAnswer(stableRows, stable.filter(_.getInt(0) != 1))
        }
      }
  }

  test("incrementally refresh JSON_TUPLE in a lateral view") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, payload STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT id, first, second FROM events " +
        "LATERAL VIEW json_tuple(payload, 'a', 'b') x AS first, second"
      createView(definition)
      insertEvents("""(1, '{"a":"1","b":"2"}'), (2, '{"b":"3"}')""")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 2").head()
      sql("""UPDATE events SET payload = '{"a":"4"}' WHERE id = 1""")
      assert(refresh().nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE id = 1"), Row(1, "4", null))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 2"), stable)
    }
  }

  test("incrementally refresh UNPIVOT as values enter and leave its NULL filter") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, x INT, y INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT id, metric, reading FROM events UNPIVOT (reading FOR metric IN (x, y))"
      createView(definition)
      insertEvents("(1, 4, NULL), (2, 3, 7)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 1 AND metric = 'x'").head()
      sql("UPDATE events SET y = 6 WHERE id = 1")
      val added = refresh()
      assert(added.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 1 AND metric = 'x'"), stable)
      sql("UPDATE events SET x = NULL WHERE id = 1")
      assert(refresh().nextRowId() == added.nextRowId())
      checkAnswer(sql("SELECT metric, reading FROM pose_mv WHERE id = 1"), Row("y", 6))
    }
  }

  test("incrementally refresh PIVOT when rows change cells or are removed") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g INT, kind STRING, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT g, positive, negative
          |FROM (SELECT g, kind, value FROM events)
          |PIVOT (sum(value) FOR kind IN ('positive' AS positive, 'negative' AS negative))
          |""".stripMargin
      createView(definition)
      insertEvents("(1, 7, 'positive', 4), (2, 7, 'negative', 10)")
      insertEvents("(3, 9, 'positive', 99)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 9").head()
      sql("UPDATE events SET kind = 'negative' WHERE id = 1")
      val moved = refresh()
      assert(moved.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT positive, negative FROM pose_mv WHERE g = 7"), Row(null, 14L))
      deleteWithDv(2)
      refresh()
      checkAnswer(sql("SELECT positive, negative FROM pose_mv WHERE g = 7"), Row(null, 4L))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 9"), stable)
    }
  }

  test("track projected fields through UNION ALL over bare TABLE inputs") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        name =>
          sql(
            s"CREATE TABLE $name (id INT, value INT, tag STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      val definition = "TABLE events UNION ALL TABLE annotations"
      createView(definition)
      insertEvents("(1, 7, 'stable')")
      sql("INSERT INTO annotations VALUES (2, 10, 'changed'), (3, 20, 'stable')")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id <> 2").collect().toSeq
      sql("UPDATE annotations SET value = 11 WHERE id = 2")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id <> 2"), stable)
    }
  }

  test("reject source metadata referenced inside a compound query projection") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val failure = intercept[IllegalArgumentException] {
        createView(
          "SELECT id FROM (SELECT id, _ROW_ID AS source_id FROM events) e UNION ALL SELECT id FROM events")
      }
      assert(failure.getMessage.contains("can use only physical source columns"))
    }
  }

  test("incrementally refresh scalar aggregates over a distinct subquery") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, value INT, tag STRING, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT count(*) AS n, count(DISTINCT value) AS d, min(value) AS low
          |FROM (SELECT DISTINCT value, tag FROM events WHERE enabled) values_by_tag
          |""".stripMargin
      createView(definition)
      insertEvents("(1, 10, 'same', true), (2, 10, 'same', true)")
      insertEvents("(3, 10, 'other', true), (4, NULL, 'unknown', true), (5, 30, 'stable', true)")

      def refresh(expected: Row): Snapshot = {
        val snapshot = checkQueryRefresh("*", definition, Seq("events"))
        assert(snapshot.refreshState().scalarAggregates().size() == 3)
        checkAnswer(sql("SELECT * FROM pose_mv"), expected)
        snapshot
      }

      val initial = refresh(Row(4L, 2L, 10))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv").head()
      deleteWithDv(1)
      val oneCopy = refresh(Row(4L, 2L, 10))
      assert(oneCopy.nextRowId() == initial.nextRowId())
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv"), stable)

      sql("UPDATE events SET enabled = false WHERE id = 2")
      refresh(Row(3L, 2L, 10))
      sql("UPDATE events SET value = 15 WHERE id = 3")
      refresh(Row(3L, 2L, 15))
    }
  }

  test("refresh DISTINCT over changed inner join pairs") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, weight INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT DISTINCT e.score + a.weight AS value FROM events e JOIN annotations a ON e.k = a.k"
      createView(definition)
      insertEvents("(1, 7, 10), (2, 7, 20), (3, 8, 100), (4, 9, 30)")
      sql("INSERT INTO annotations VALUES (11, 7, 1), (12, 7, 2), (13, 8, 99), (14, 9, -19)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val original = targetSql("SELECT value, _ROW_ID FROM pose_mv").collect().toSeq
      insertEvents("(5, 7, 10)")
      sql("INSERT INTO annotations VALUES (15, 7, 1)")
      val existing = refresh()
      assert(existing.nextRowId() == initial.nextRowId())
      checkAnswer(targetSql("SELECT value, _ROW_ID FROM pose_mv"), original)

      deleteWithDv(1)
      sql("DELETE FROM events WHERE id = 5")
      val otherKey = refresh()
      assert(otherKey.nextRowId() == existing.nextRowId())
      checkAnswer(
        targetSql("SELECT value, _ROW_ID FROM pose_mv WHERE value IN (11, 12)"),
        original.filter(_.getInt(0) == 11))
      deleteWithDv(4)
      assert(refresh().nextRowId() == otherKey.nextRowId())
      checkAnswer(sql("SELECT value FROM pose_mv"), Seq(Row(21), Row(22), Row(199)))
    }
  }

  test("refresh UNION DISTINCT when copies move between inputs") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, weight INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT value FROM events UNION DISTINCT SELECT weight FROM annotations"
      createView(definition)
      insertEvents("(1, 7), (2, 999)")
      sql("INSERT INTO annotations VALUES (11, 7), (12, 9), (13, NULL)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val seven = targetSql("SELECT _ROW_ID FROM pose_mv WHERE value = 7").head()
      val missing = targetSql("SELECT _ROW_ID FROM pose_mv WHERE value IS NULL").head()
      sql("UPDATE annotations SET weight = 8 WHERE id = 11")
      val oneCopy = refresh()
      assert(oneCopy.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE value = 7"), seven)

      deleteWithDv(1)
      val removed = refresh()
      assert(removed.nextRowId() == oneCopy.nextRowId())
      insertEvents("(3, NULL)")
      sql("UPDATE annotations SET weight = 11 WHERE id = 13")
      val moved = refresh()
      assert(moved.nextRowId() == removed.nextRowId().longValue() + 1L)
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE value IS NULL"), missing)

      sql("INSERT INTO annotations SELECT CAST(id AS INT), CAST(id AS INT) FROM range(100, 250)")
      val large = refresh()
      assert(large.nextRowId() == moved.nextRowId().longValue() + 150L)
      assert(refresh().id() == large.id())
    }
  }

  for (operator <- Seq("INTERSECT", "EXCEPT"); quantifier <- Seq("DISTINCT", "ALL")) {
    test(s"incrementally refresh $operator $quantifier with duplicate and NULL tuples") {
      withTable("events", "annotations", "pose_mv") {
        sql(
          s"CREATE TABLE events (id INT, value INT, label STRING) TBLPROPERTIES ($dataEvolutionOptions)")
        sql(
          s"CREATE TABLE annotations (id INT, weight INT, tag STRING) TBLPROPERTIES ($dataEvolutionOptions)")
        val definition =
          s"SELECT value, label FROM events $operator $quantifier SELECT weight, tag FROM annotations"
        createView(definition)
        insertEvents(
          "(1, 7, 'duplicate'), (2, 7, 'duplicate'), (3, 7, 'duplicate'), (4, NULL, 'missing'), " +
            "(5, NULL, 'missing'), (6, 8, 'left'), (7, 999, 'stable'), (8, 999, 'stable'), " +
            "(9, 1000, 'unmatched')")
        sql("""
              |INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES
              |(11, 7, 'duplicate'), (12, 7, 'duplicate'), (13, NULL, 'missing'),
              |(14, 8, 'right'), (15, 999, 'stable')
              |""".stripMargin)

        val intersect = operator == "INTERSECT"
        val all = quantifier == "ALL"
        val copies = (intersect, all) match {
          case (true, true) => Seq(2L, 1L, 0L, 1L)
          case (true, false) => Seq(1L, 1L, 0L, 1L)
          case (false, true) => Seq(1L, 2L, 3L, 1L)
          case (false, false) => Seq(0L, 0L, 1L, 0L)
        }

        def refresh(round: Int): Snapshot = {
          val snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
          checkAnswer(sql("SELECT count(*) FROM pose_mv WHERE value = 7"), Row(copies(round)))
          snapshot
        }

        val initial = refresh(0)
        def stableRows = targetSql("SELECT value, _ROW_ID FROM pose_mv WHERE value >= 999")
        val stable = stableRows.collect().toSeq
        assert(stable.nonEmpty)
        val before = targetSql("SELECT _ROW_ID FROM pose_mv WHERE value = 7").collect().toSet

        deleteWithDv(11, "annotations")
        val oneRemoved = refresh(1)
        val after = targetSql("SELECT _ROW_ID FROM pose_mv WHERE value = 7").collect().toSet
        assert(after.intersect(before).size.toLong == math.min(copies(0), copies(1)))
        assert(
          oneRemoved.nextRowId() == initial.nextRowId().longValue() +
            math.max(copies(1) - copies(0), 0L))

        deleteWithDv(12, "annotations")
        refresh(2)
        sql("UPDATE events SET value = NULL, label = 'missing' WHERE id = 1")
        sql("UPDATE annotations SET weight = 7, tag = 'duplicate' WHERE id = 13")
        val bothChanged = refresh(3)
        checkAnswer(stableRows, stable)
        val nullCopies = if (intersect) 0L else if (all) 3L else 1L
        checkAnswer(sql("SELECT count(*) FROM pose_mv WHERE value IS NULL"), Row(nullCopies))
        assert(refresh(3).id() == bothChanged.id())
      }
    }
  }

  test("incrementally refresh scalar aggregates over INTERSECT ALL with many changed tuples") {
    withTable("events", "annotations", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, value INT, label STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, weight INT, tag STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT count(*) AS n, count(DISTINCT value) AS d, min(value) AS low
          |FROM (
          |  SELECT value, label FROM events INTERSECT ALL SELECT weight, tag FROM annotations
          |) tuples""".stripMargin
      createView(definition)
      insertEvents("(1, 5, 'stable'), (2, 5, 'temporary'), (3, 999, 'stable')")
      sql("""
            |INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES
            |(11, 5, 'stable'), (12, 5, 'temporary'), (13, 999, 'stable')
            |""".stripMargin)

      def refresh(expected: Row): Unit = {
        checkQueryRefresh("*", definition, Seq("events", "annotations"))
        checkAnswer(sql("SELECT * FROM pose_mv"), expected)
      }

      refresh(Row(3L, 2L, 5))
      deleteWithDv(12, "annotations")
      refresh(Row(2L, 2L, 5))
      sql("INSERT INTO events SELECT CAST(id AS INT), CAST(id AS INT), 'bulk' FROM range(100, 250)")
      sql(
        "INSERT INTO annotations SELECT CAST(id AS INT), CAST(id AS INT), 'bulk' FROM range(100, 250)")
      refresh(Row(152L, 152L, 5))

      val stable = targetSql("SELECT _ROW_ID FROM pose_mv").head()
      sql("UPDATE events SET label = 'no match' WHERE id = 2")
      refresh(Row(152L, 152L, 5))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv"), stable)
    }
  }

  test("refresh INTERSECT ALL over UNION ALL when an unprojected tuple field changes") {
    withTable("events", "more_events", "annotations", "pose_mv") {
      Seq("events", "more_events", "annotations").foreach {
        name =>
          sql(
            s"CREATE TABLE $name (id INT, value INT, label STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      val definition =
        """SELECT value FROM (
          |  (TABLE events UNION ALL TABLE more_events) INTERSECT ALL TABLE annotations
          |) tuples""".stripMargin
      createView(definition)
      insertEvents("(1, 7, 'first'), (2, 999, 'stable')")
      sql("INSERT INTO more_events VALUES (3, 8, 'old')")
      sql("INSERT INTO annotations VALUES (1, 7, 'first'), (2, 999, 'stable'), (3, 8, 'old')")

      def refresh(): Snapshot =
        checkQueryRefresh("*", definition, Seq("events", "more_events", "annotations"))

      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE value = 999").head()
      sql("UPDATE more_events SET label = 'new' WHERE id = 3")
      assert(refresh().nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT value FROM pose_mv"), Seq(Row(7), Row(999)))
      sql("UPDATE annotations SET label = 'new' WHERE id = 3")
      assert(refresh().nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE value = 999"), stable)
    }
  }

  Seq("LEFT OUTER", "RIGHT OUTER", "FULL OUTER", "LEFT SEMI", "LEFT ANTI").foreach {
    kind =>
      test(s"refresh a $kind join as matches appear and disappear") {
        withTable("events", "annotations", "pose_mv") {
          sql(s"CREATE TABLE events (id INT, k INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
          sql(
            s"CREATE TABLE annotations (id INT, k INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
          val oneSide = kind == "LEFT SEMI" || kind == "LEFT ANTI"
          val left = "e.id AS event"
          val columns = if (oneSide) left else s"$left, a.id AS annotation"
          val from = s"FROM events e $kind JOIN annotations a ON e.k = a.k AND e.tag = a.tag"
          val key = kind match {
            case "RIGHT OUTER" => "a.k"
            case "FULL OUTER" => "coalesce(e.k, a.k)"
            case _ => "e.k"
          }
          val definition = s"SELECT $key AS join_key, $columns $from"
          createView(definition)
          insertEvents("(10, 7, 1), (11, 7, 2), (12, NULL, 1), (13, 80, 1)")

          def refresh(): Snapshot =
            checkQueryRefresh("*", definition, Seq("events", "annotations"))

          refresh()
          sql("INSERT INTO annotations VALUES (20, 7, 1), (21, NULL, 1), (22, 9, 1)")
          refresh()
          sql("UPDATE annotations SET tag = 2 WHERE id = 20")
          refresh()
          sql("DELETE FROM annotations WHERE id = 20")
          refresh()
        }
      }
  }
}
