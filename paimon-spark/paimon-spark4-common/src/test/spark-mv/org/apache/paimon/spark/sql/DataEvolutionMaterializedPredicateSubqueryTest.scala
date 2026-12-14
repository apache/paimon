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

import org.apache.spark.sql.Row

class DataEvolutionMaterializedPredicateSubqueryTest
  extends DataEvolutionMaterializedQueryTestBase {

  private val Sources = Seq("events", "annotations")

  private def createSources(leftSchema: String, rightSchema: String): Unit = {
    sql(s"CREATE TABLE events ($leftSchema) TBLPROPERTIES ($dataEvolutionOptions)")
    sql(s"CREATE TABLE annotations ($rightSchema) TBLPROPERTIES ($dataEvolutionOptions)")
  }

  private def refresh(definition: String): Snapshot = checkQueryRefresh("*", definition, Sources)

  Seq("EXISTS", "NOT EXISTS", "IN").foreach {
    kind =>
      test(s"incrementally refresh $kind and retain an unaffected key") {
        withTable("events", "annotations", "pose_mv") {
          createSources("id INT, k INT, value INT", "id INT, k INT, enabled BOOLEAN")
          insertEvents("(1, 7, 10)")
          val stableId = if (kind == "NOT EXISTS") 3 else 2
          val stableKey = if (kind == "NOT EXISTS") 10 else 9
          if (stableId == 3) insertEvents("(2, 9, 20)")
          insertEvents(s"($stableId, $stableKey, 90)")
          val events = table("events")
          val unrelated = deltaFiles(events, events.latestSnapshot().get()).head.fileName()
          if (stableId == 2) insertEvents("(3, 10, 30)")
          sql("INSERT INTO annotations VALUES (11, 7, true), (12, 7, false)")
          sql("INSERT INTO annotations VALUES (13, 9, true)")
          val predicate = if (kind == "IN") {
            "e.k IN (SELECT a.k FROM annotations a WHERE a.enabled)"
          } else {
            s"$kind (SELECT 1 FROM annotations a WHERE a.k = e.k AND a.enabled)"
          }
          val definition = s"SELECT e.id, e.value FROM events e WHERE $predicate"
          createView(definition)
          val initial = targetSnapshot
          checkSourcePositions(initial, Sources)
          val stable = targetSql(s"SELECT _ROW_ID FROM pose_mv WHERE id = $stableId").head()

          sql("UPDATE annotations SET enabled = false WHERE id = 11")
          val pruned = withUnavailableDataFile(events, unrelated) {
            sql("REFRESH MATERIALIZED VIEW pose_mv")
            targetSnapshot
          }
          assert(pruned.id() == initial.id() + 1L)
          assert(refresh(definition).id() == pruned.id())
          checkAnswer(targetSql(s"SELECT _ROW_ID FROM pose_mv WHERE id = $stableId"), stable)
          if (kind == "NOT EXISTS") {
            checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(3)))
          } else {
            checkAnswer(sql("SELECT id FROM pose_mv"), Row(2))
          }

          sql("UPDATE annotations SET enabled = true WHERE id = 12")
          sql("UPDATE events SET value = 11 WHERE id = 1")
          val updated = refresh(definition)
          assert(updated.id() == pruned.id() + 1L)
          deleteWithDv(12, "annotations")
          val deleted = refresh(definition)
          assert(deleted.id() == updated.id() + 1L)
          checkAnswer(targetSql(s"SELECT _ROW_ID FROM pose_mv WHERE id = $stableId"), stable)
        }
      }
  }

  test("refresh a self-correlated EXISTS with a single source cursor") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, k INT, visible BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 7, false), (2, 7, true), (3, 8, false), (4, 9, true)")
      val definition =
        """SELECT e.id FROM events e
          |WHERE EXISTS (SELECT 1 FROM events a WHERE a.k = e.k AND a.visible)""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      checkSourcePositions(initial, Seq("events"))
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(2), Row(4)))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 4").head()

      sql("UPDATE events SET visible = true WHERE id = 3")
      deleteWithDv(2)
      val refreshed = checkQueryRefresh("*", definition, Seq("events"))
      assert(refreshed.id() == initial.id() + 1L)
      assert(refreshed.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(3), Row(4)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 4"), stable)
    }
  }

  Seq("EXISTS" -> true, "NOT EXISTS" -> false).foreach {
    case (kind, exists) =>
      test(s"pin both sources for an uncorrelated $kind predicate") {
        withTable("events", "annotations", "pose_mv") {
          createSources("id INT", "id INT, enabled BOOLEAN")
          insertEvents("(1), (2)")
          val definition =
            s"SELECT id FROM events WHERE $kind (SELECT 1 FROM annotations WHERE enabled)"
          createView(definition)
          val first = targetSnapshot
          checkSourcePositions(first, Sources)
          checkAnswer(sql("SELECT id FROM pose_mv"), if (exists) Seq.empty else Seq(Row(1), Row(2)))

          sql("INSERT INTO annotations VALUES (11, false), (12, true)")
          val added = refresh(definition)
          assert(added.id() == first.id() + 1L)
          checkAnswer(sql("SELECT id FROM pose_mv"), if (exists) Seq(Row(1), Row(2)) else Seq.empty)
          deleteWithDv(12, "annotations")
          val deleted = refresh(definition)
          assert(deleted.id() == added.id() + 1L)
          checkAnswer(sql("SELECT id FROM pose_mv"), if (exists) Seq.empty else Seq(Row(1), Row(2)))
        }
      }
  }

  test("refresh NOT IN across an empty right side and first and last NULL changes") {
    withTable("events", "annotations", "pose_mv") {
      createSources("id INT, k INT", "id INT, k INT")
      insertEvents("(1, NULL), (2, 7)")
      val events = table("events")
      val leftFile = deltaFiles(events, events.latestSnapshot().get()).head.fileName()
      insertEvents("(3, 9)")
      val unrelated = deltaFiles(events, events.latestSnapshot().get()).head.fileName()
      val definition = "SELECT id, k FROM events WHERE k NOT IN (SELECT k FROM annotations)"
      createView(definition)
      val initial = targetSnapshot
      checkSourcePositions(initial, Sources)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, null), Row(2, 7), Row(3, 9)))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 3").head()

      def refreshWithoutUnrelatedFile(): Snapshot = {
        val result = withUnavailableDataFile(events, unrelated) {
          sql("REFRESH MATERIALIZED VIEW pose_mv")
          targetSnapshot
        }
        assert(refresh(definition).id() == result.id())
        result
      }

      sql("INSERT INTO annotations VALUES (11, 7), (12, 8)")
      val nonNull = refreshWithoutUnrelatedFile()
      assert(nonNull.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(3, 9))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 3"), stable)

      sql(
        "INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES (13, NULL), (14, NULL), (15, 8)")
      val blocked = refresh(definition)
      assert(blocked.nextRowId() == nonNull.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty)

      deleteWithDv(13, "annotations")
      val stillBlocked = withUnavailableDataFile(events, leftFile) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        targetSnapshot
      }
      assert(stillBlocked.id() == blocked.id() + 1L)
      assert(stillBlocked.nextRowId() == blocked.nextRowId())
      assert(refresh(definition).id() == stillBlocked.id())
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty)

      deleteWithDv(14, "annotations")
      val unblocked = refresh(definition)
      assert(unblocked.nextRowId() == stillBlocked.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(3, 9))
      val unblockedRow = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 3").head()

      sql("TRUNCATE TABLE annotations")
      val empty = refreshWithoutUnrelatedFile()
      assert(empty.nextRowId() == unblocked.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, null), Row(2, 7), Row(3, 9)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 3"), unblockedRow)
    }
  }

  test("prune the unchanged left keys of a NULL-free NOT IN during right DV changes") {
    withTable("events", "annotations", "pose_mv") {
      createSources("id INT, k INT, value INT", "id INT, k INT, enabled BOOLEAN")
      insertEvents("(1, 7, 10), (2, NULL, 20)")
      val events = table("events")
      val affected = deltaFiles(events, events.latestSnapshot().get()).head.fileName()
      insertEvents("(3, 9, 90)")
      val unrelated = deltaFiles(events, events.latestSnapshot().get()).head.fileName()
      sql(
        "INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES (11, 7, true), (12, 7, true), (13, 8, true)")
      val definition =
        "SELECT id, value FROM events WHERE k NOT IN (SELECT k FROM annotations WHERE enabled)"
      createView(definition)
      val first = targetSnapshot
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 3").head()

      def refreshWithoutFile(file: String): Snapshot = {
        val result = withUnavailableDataFile(events, file) {
          sql("REFRESH MATERIALIZED VIEW pose_mv")
          targetSnapshot
        }
        assert(refresh(definition).id() == result.id())
        result
      }

      deleteWithDv(11, "annotations")
      val duplicated = refreshWithoutFile(affected)
      assert(duplicated.id() == first.id() + 1L)
      assert(duplicated.nextRowId() == first.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(3, 90))

      sql("UPDATE annotations SET enabled = false WHERE id = 12")
      sql("UPDATE events SET value = 11 WHERE id = 1")
      val removed = refreshWithoutFile(unrelated)
      assert(removed.nextRowId() == duplicated.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 11), Row(3, 90)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 3"), stable)
    }
  }

  test("skip right data outside the NULL probe when NOT IN switches modes") {
    withTable("events", "annotations", "pose_mv") {
      createSources("id INT, k INT", "id INT, k INT")
      insertEvents("(1, 7), (2, 8), (3, 9)")
      sql("INSERT INTO annotations VALUES (11, 7)")
      val definition = "SELECT id, k FROM events WHERE k NOT IN (SELECT k FROM annotations)"
      createView(definition)
      val first = targetSnapshot
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(2, 8), Row(3, 9)))

      sql("""INSERT INTO annotations
            |SELECT /*+ COALESCE(1) */ CAST(id + 1000 AS INT), CAST(id + 1000 AS INT)
            |FROM range(256)""".stripMargin)
      val right = table("annotations")
      val wide = deltaFiles(right, right.latestSnapshot().get()).head.fileName()
      sql("INSERT INTO annotations VALUES (999, NULL)")
      val blocked = withUnavailableDataFile(right, wide) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        targetSnapshot
      }
      assert(blocked.id() == first.id() + 1L)
      assert(blocked.nextRowId() == first.nextRowId())
      assert(refresh(definition).id() == blocked.id())
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty)

      sql("INSERT OVERWRITE annotations VALUES (12, 8)")
      val unblocked = withUnavailableDataFile(right, wide) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        targetSnapshot
      }
      assert(unblocked.id() == blocked.id() + 1L)
      assert(unblocked.nextRowId() == blocked.nextRowId().longValue() + 2L)
      assert(refresh(definition).id() == unblocked.id())
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 7), Row(3, 9)))
    }
  }

  test("preserve a NOT IN branch inside a union when another branch stays stable") {
    withTable("events", "annotations", "pose_mv") {
      createSources("id INT, k INT", "id INT, k INT, enabled BOOLEAN")
      insertEvents("(1, 7), (2, 8), (3, 9)")
      sql("INSERT INTO annotations VALUES (11, NULL, true), (12, 7, true)")
      val definition =
        """WITH right_keys AS (SELECT k FROM annotations WHERE enabled)
          |SELECT id FROM events WHERE k NOT IN (SELECT k FROM right_keys)
          |UNION ALL SELECT id + 100 AS id FROM events WHERE k = 9""".stripMargin
      createView(definition)
      val blocked = targetSnapshot
      checkAnswer(sql("SELECT id FROM pose_mv"), Row(103))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 103").head()

      sql("UPDATE annotations SET enabled = false WHERE id = 11")
      val unblocked = refresh(definition)
      assert(unblocked.nextRowId() == blocked.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(2), Row(3), Row(103)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 103"), stable)

      sql("UPDATE annotations SET enabled = true WHERE id = 11")
      val blockedAgain = refresh(definition)
      assert(blockedAgain.nextRowId() == unblocked.nextRowId())
      checkAnswer(sql("SELECT id FROM pose_mv"), Row(103))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 103"), stable)
    }
  }

  test("preserve the NULL semantics of tuple NOT IN at the pinned snapshots") {
    withTable("events", "annotations", "pose_mv") {
      createSources("id INT, k INT, tag STRING", "id INT, k INT, tag STRING")
      insertEvents("(1, 7, 'x'), (2, 8, 'x'), (3, 7, NULL), (4, 9, 'z')")
      sql("INSERT INTO annotations VALUES (11, 7, NULL), (12, 9, 'z')")
      val definition =
        "SELECT id FROM events WHERE (k, tag) NOT IN (SELECT k, tag FROM annotations)"
      createView(definition)
      val first = targetSnapshot
      checkAnswer(sql("SELECT id FROM pose_mv"), Row(2))

      sql("UPDATE annotations SET tag = 'y' WHERE id = 11")
      val refreshed = refresh(definition)
      assert(refreshed.id() == first.id() + 1L)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(2)))
    }
  }

  test("skip a NULL-blocked branch in the unchanged inputs of DISTINCT") {
    withTable("events", "annotations", "fallback", "pose_mv") {
      createSources("id INT, k INT", "id INT, k INT")
      sql(s"CREATE TABLE fallback (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 7), (3, 9)")
      sql("INSERT INTO annotations VALUES (11, NULL)")
      sql("INSERT INTO fallback SELECT /*+ COALESCE(1) */ * FROM VALUES (1), (2)")
      val definition =
        """SELECT DISTINCT id FROM (
          |  SELECT id FROM events WHERE k NOT IN (SELECT k FROM annotations)
          |  UNION ALL SELECT id FROM fallback
          |) combined""".stripMargin
      createView(definition)
      val first = targetSnapshot
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 2").head()

      sql("INSERT INTO annotations VALUES (12, 7), (13, 9)")
      val right = table("annotations")
      val unrelated = deltaFiles(right, right.latestSnapshot().get()).head.fileName()
      deleteWithDv(1, "fallback")
      val refreshed = withUnavailableDataFile(right, unrelated) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        targetSnapshot
      }
      assert(refreshed.id() == first.id() + 1L)
      assert(refreshed.nextRowId() == first.nextRowId())
      assert(
        checkQueryRefresh("*", definition, Seq("events", "annotations", "fallback")).id() ==
          refreshed.id())
      checkAnswer(sql("SELECT id FROM pose_mv"), Row(2))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 2"), stable)
    }
  }

  test("preserve correlation when only one right group contains a NULL") {
    withTable("events", "annotations", "pose_mv") {
      createSources("id INT, k INT, tag INT", "id INT, k INT, tag INT")
      insertEvents("(1, 7, 1), (2, 7, 2), (3, 9, 2)")
      sql("INSERT INTO annotations VALUES (11, NULL, 1), (12, 9, 2)")
      val definition =
        """SELECT e.id FROM events e
          |WHERE e.k NOT IN (SELECT a.k FROM annotations a WHERE a.tag = e.tag)""".stripMargin
      createView(definition)
      val first = targetSnapshot
      checkAnswer(sql("SELECT id FROM pose_mv"), Row(2))

      sql("UPDATE annotations SET k = 8 WHERE id = 11")
      val refreshed = refresh(definition)
      assert(refreshed.id() == first.id() + 1L)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(2)))
    }
  }

  test("keep guarded ANSI casts inside the original IN subquery") {
    withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
      withTable("events", "annotations", "pose_mv") {
        createSources("id INT, k INT", "id INT, raw STRING, enabled BOOLEAN")
        insertEvents("(1, 7), (2, 8)")
        sql("INSERT INTO annotations VALUES (11, '7', true)")
        val definition =
          """SELECT id FROM events WHERE k IN (
            | SELECT CAST(raw AS INT) FROM annotations WHERE enabled
            |)""".stripMargin
        createView(definition)
        val first = targetSnapshot

        sql("INSERT INTO annotations VALUES (12, 'invalid', false), (13, '8', true)")
        val refreshed = refresh(definition)
        assert(refreshed.id() == first.id() + 1L)
        checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(2)))

        sql("UPDATE annotations SET enabled = true WHERE id = 12")
        val error = intercept[Exception](sql("REFRESH MATERIALIZED VIEW pose_mv"))
        assert(error.getMessage.contains("CAST_INVALID_INPUT"))
        assert(targetSnapshot.id() == refreshed.id())
        checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(2)))
      }
    }
  }

  test("replay a predicate Spark prunes before rewriting its correlation") {
    withTable("events", "annotations", "pose_mv") {
      createSources("id INT, k INT", "id INT, k INT")
      insertEvents("(1, 7)")
      sql("INSERT INTO annotations VALUES (11, 9)")
      val definition =
        """SELECT e.id FROM events e
          |WHERE false AND EXISTS (
          |  SELECT a.id FROM annotations a WHERE a.k = e.k OR true
          |)""".stripMargin
      checkAnswer(sql(definition), Seq.empty)
      createView(definition)
      val first = targetSnapshot
      checkSourcePositions(first, Sources)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq.empty)

      sql("INSERT INTO annotations VALUES (12, 7)")
      val refreshed = refresh(definition)
      assert(refreshed.id() == first.id() + 1L)
      assert(refreshed.nextRowId() == first.nextRowId())
    }
  }

  test("reject source metadata used by a predicate subquery") {
    withTable("events", "annotations", "pose_mv") {
      createSources("id INT", "id INT")
      val failure = intercept[IllegalArgumentException] {
        createView(
          "SELECT id FROM events e WHERE EXISTS (SELECT 1 FROM annotations a WHERE a._ROW_ID = e.id)")
      }
      assert(failure.getMessage.contains("physical source columns"))
      assert(!spark.catalog.tableExists("pose_mv"))
    }
  }

  test("reject scalar subqueries and disjunctive predicate subqueries") {
    withTable("events", "annotations", "pose_mv") {
      createSources("id INT", "id INT")
      val invalid =
        Seq("id = (SELECT id FROM annotations)", "id = 0 OR EXISTS (SELECT 1 FROM annotations)")
      invalid.foreach {
        predicate =>
          val failure = intercept[IllegalArgumentException] {
            createView(s"SELECT id FROM events WHERE $predicate")
          }
          assert(failure.getMessage.contains("must be a SELECT"))
          assert(!spark.catalog.tableExists("pose_mv"))
      }
    }
  }
}
