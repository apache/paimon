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
import org.apache.paimon.types.DataTypes

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.parser.extensions.PaimonParseException

class DataEvolutionMaterializedSetAndExpansionTest extends DataEvolutionMaterializedQueryTestBase {

  test("refresh both sources and preserve unchanged projected copies") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        name =>
          sql(
            s"CREATE TABLE $name (id INT, value INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      insertEvents("(1, 10, true), (2, 20, false), (3, NULL, true)")
      val definition = "SELECT id, value FROM events WHERE enabled UNION ALL " +
        "SELECT id, value FROM annotations WHERE enabled"
      createView(definition)
      val initial = targetSnapshot
      checkSourcePositions(initial, Seq("events", "annotations"))
      val stable = targetSql("SELECT id, _ROW_ID FROM pose_mv").collect().toSeq

      sql("INSERT INTO annotations VALUES (1, 10, true), (4, 40, false)")
      deleteWithDv(1)
      val moved = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      assert(moved.id() == initial.id() + 1L)
      assert(moved.nextRowId() == initial.nextRowId())
      checkAnswer(targetSql("SELECT id, _ROW_ID FROM pose_mv"), stable)

      sql("UPDATE events SET enabled = true WHERE id = 2")
      sql("UPDATE annotations SET value = 11 WHERE id = 1")
      val updated = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      assert(updated.id() == moved.id() + 1L)
      assert(updated.nextRowId() == moved.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 11), Row(2, 20), Row(3, null)))
      assert(checkQueryRefresh("*", definition, Seq("events", "annotations")).id() == updated.id())
    }
  }

  test("apply large projected deletions without reallocating surviving rows") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        name => sql(s"CREATE TABLE $name (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      sql("INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT) FROM range(1, 401)")
      sql("INSERT INTO annotations SELECT CAST(id AS INT) FROM range(301, 501)")
      val definition = "SELECT id FROM events UNION ALL SELECT id FROM annotations"
      createView(definition)
      val initial = targetSnapshot
      val stable =
        targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id > 400").collect().toSeq

      sql("DELETE FROM events WHERE id <= 300")
      val deleted = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      assert(deleted.id() == initial.id() + 1L)
      assert(deleted.nextRowId() == initial.nextRowId())
      assert(deleted.indexManifest() != initial.indexManifest())
      checkAnswer(targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id > 400"), stable)
    }
  }

  test("rebuild from pinned sources when old data files are unavailable") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        name => sql(s"CREATE TABLE $name (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      insertEvents("(1)")
      sql("INSERT INTO annotations VALUES (2)")
      val definition = "SELECT id FROM events UNION ALL SELECT id FROM annotations"
      createView(definition)
      val initial = targetSnapshot
      val source = table("events")
      val oldFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()

      sql("INSERT OVERWRITE TABLE events VALUES (3)")
      sql("INSERT INTO annotations VALUES (4)")
      withUnavailableDataFile(source, oldFile) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
      }
      val rebuilt = targetSnapshot
      assert(rebuilt.id() == initial.id() + 1L)
      assert(rebuilt.commitKind() == Snapshot.CommitKind.OVERWRITE)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(2), Row(3), Row(4)))
      checkSourcePositions(rebuilt, Seq("events", "annotations"))
      assert(checkQueryRefresh("*", definition, Seq("events", "annotations")).id() == rebuilt.id())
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

  test("apply large projected array deletions with 64-bit deletion vectors") {
    withTable("events", "annotations", "pose_mv") {
      val layout = "id INT, k INT, value INT, enabled BOOLEAN"
      Seq("events", "annotations").foreach {
        name => sql(s"CREATE TABLE $name ($layout) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      val projection = "k, array(value, CAST(NULL AS INT)) AS readings"
      val definition = s"SELECT $projection FROM events WHERE enabled " +
        s"UNION ALL SELECT $projection FROM annotations WHERE enabled"
      createView(definition)
      sql("ALTER TABLE pose_mv SET TBLPROPERTIES ('deletion-vectors.bitmap64' = 'true')")
      val input = "CAST(id AS INT), CAST(id % 270 AS INT), " +
        "IF(id % 5 = 0, CAST(NULL AS INT), CAST(id % 270 AS INT)), true"
      sql(s"INSERT INTO events SELECT $input FROM range(540)")
      sql(s"INSERT INTO annotations SELECT $input FROM range(270)")
      insertEvents("(996, 996, 99, true), (997, 997, NULL, true)")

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

      sql("UPDATE annotations SET value = coalesce(value, 0) + 1000 WHERE id < 270")
      val replaced = refresh()
      assert(replaced.nextRowId() == deleted.nextRowId().longValue() + 270L)
      assert(replaced.indexManifest() != deleted.indexManifest())
      checkAnswer(targetSql("SELECT k, _ROW_ID FROM pose_mv WHERE k >= 996"), stable)
      assert(refresh().id() == replaced.id())
    }
  }

  test("reject partition transforms on materialized views") {
    intercept[PaimonParseException] {
      spark.sessionState.sqlParser.parsePlan(
        "CREATE MATERIALIZED VIEW pose_mv PARTITIONED BY (days(p)) AS SELECT p, id FROM events")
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
          val source = table("events")
          val unrelated =
            deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()

          def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

          val initial = refresh()
          val stable = targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE value = 2 OR id <> 1")
            .collect()
            .toSeq
          sql("UPDATE events SET items = array(2, 3) WHERE id = 1")
          val changed = checkQueryRefreshWithoutFile("events", unrelated, definition)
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

  test("incrementally refresh explode in a derived table") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, items ARRAY<INT>) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, array(1, 2, 3)), (2, array(4))")
      val definition = "SELECT id, value FROM " +
        "(SELECT id, explode(items) AS value FROM events) q WHERE value > 1"
      createView(definition)
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      val stable =
        targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE value IN (3, 4)").collect().toSeq

      sql("UPDATE events SET items = array(1, 3, 5) WHERE id = 1")
      val refreshed = checkQueryRefresh("*", definition, Seq("events"))
      assert(refreshed.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE value IN (3, 4)"), stable)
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

  test("retain distinct timestamps when another nanosecond copy survives") {
    withTable("events", "pose_mv") {
      createTimestampEvents(DataTypes.TIMESTAMP(9))
      val definition = "SELECT DISTINCT captured_at FROM events"
      createView(definition)

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv").collect().toSeq
      assert(stable.size == 2)
      deleteWithDv(1)
      val oneCopy = refresh()
      assert(oneCopy.id() == initial.id() + 1L)
      assert(oneCopy.nextRowId() == initial.nextRowId())
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv"), stable)
      sql("DELETE FROM events WHERE id = 2")
      assert(refresh().nextRowId() == oneCopy.nextRowId())
    }
  }

  test("refresh UNION DISTINCT when copies move between inputs") {
    withTable("events", "annotations", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, value INT) TBLPROPERTIES ($dataEvolutionOptions, 'file.format' = 'row')")
      sql(s"CREATE TABLE annotations (id INT, weight INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT value FROM events UNION DISTINCT SELECT weight FROM annotations"
      createView(definition)
      insertEvents("(1, 7)")
      insertEvents("(2, 999)")
      val source = table("events")
      val unrelated = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      sql("INSERT INTO annotations VALUES (11, 7), (12, 9), (13, NULL)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val seven = targetSql("SELECT _ROW_ID FROM pose_mv WHERE value = 7").head()
      val missing = targetSql("SELECT _ROW_ID FROM pose_mv WHERE value IS NULL").head()
      sql("UPDATE annotations SET weight = 8 WHERE id = 11")
      val oneCopy = withUnavailableDataFile(source, unrelated) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        targetSnapshot
      }
      assert(refresh().id() == oneCopy.id())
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

  test("apply outer filters before evaluating UNION DISTINCT candidate keys") {
    withSQLConf("spark.sql.ansi.enabled" -> "true") {
      withTable("events", "annotations", "pose_mv", "fallback_mv") {
        Seq("events", "annotations").foreach {
          name =>
            sql(
              s"CREATE TABLE $name (label STRING, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
        }
        insertEvents("('7', true)")
        sql("INSERT INTO annotations VALUES ('9', true)")
        val union =
          """SELECT CAST(label AS INT) AS value, enabled FROM events
            |UNION DISTINCT
            |SELECT CAST(label AS INT), enabled FROM annotations""".stripMargin
        val definition = s"SELECT value FROM ($union) keys WHERE enabled"
        val fallbackDefinition =
          s"""SELECT value FROM (
             |  SELECT value, enabled, explode(array(value)) AS item FROM ($union) keys
             |) expanded WHERE enabled AND item > 1""".stripMargin
        createView(definition)
        sql(s"CREATE MATERIALIZED VIEW fallback_mv AS $fallbackDefinition")
        val initial = targetSnapshot
        val stable = targetSql("SELECT value, _ROW_ID FROM pose_mv").collect().toSeq

        insertEvents("('invalid', false)")
        checkAnswer(sql(definition), Seq(Row(7), Row(9)))
        val filtered = checkQueryRefresh("*", definition, Seq("events", "annotations"))
        assert(filtered.id() == initial.id() + 1L)
        assert(filtered.nextRowId() == initial.nextRowId())

        sql("INSERT INTO annotations VALUES ('11', true), ('invalid', NULL)")
        val refreshed = checkQueryRefresh("*", definition, Seq("events", "annotations"))
        assert(refreshed.nextRowId() == filtered.nextRowId().longValue() + 1L)
        checkAnswer(targetSql("SELECT value, _ROW_ID FROM pose_mv WHERE value IN (7, 9)"), stable)

        sql("REFRESH MATERIALIZED VIEW fallback_mv")
        checkAnswer(sql("SELECT * FROM fallback_mv"), sql(fallbackDefinition).collect().toSeq)
        val rebuilt = table("fallback_mv").snapshotManager().latestSnapshot()
        assert(rebuilt.commitKind() == Snapshot.CommitKind.OVERWRITE)
        checkSourcePositions(rebuilt, Seq("events", "annotations"))
      }
    }
  }

  test("refresh a DISTINCT representative with non-binary string equality") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        name =>
          sql(s"CREATE TABLE $name (id INT, label STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      insertEvents("(1, 'A')")
      sql("INSERT INTO annotations VALUES (2, 'a')")
      val definition =
        """SELECT hex(CAST(label AS BINARY)) AS encoded FROM (
          |  SELECT DISTINCT label FROM (
          |    SELECT collate(label, 'UTF8_LCASE') AS label FROM events
          |    UNION ALL
          |    SELECT collate(label, 'UTF8_LCASE') FROM annotations
          |  ) labels
          |) distinct_labels""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      val encoded = sql("SELECT encoded FROM pose_mv").head().getString(0)
      assert(encoded == "41" || encoded == "61")
      if (encoded == "41") deleteWithDv(1)
      else deleteWithDv(2, "annotations")
      val refreshed = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      assert(refreshed.id() == initial.id() + 1L)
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
          s"""SELECT value, label FROM (
             |  SELECT value, label FROM events $operator $quantifier SELECT weight, tag FROM annotations
             |) tuples WHERE value IS NULL OR value > 1""".stripMargin
        createView(definition)
        insertEvents(
          "(1, 7, 'duplicate'), (2, 7, 'duplicate'), (3, 7, 'duplicate'), (4, NULL, 'missing'), " +
            "(5, NULL, 'missing'), (6, 8, 'left'), (7, 999, 'stable'), (8, 999, 'stable'), " +
            "(9, 1000, 'unmatched'), (10, 1, 'filtered')")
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

}
