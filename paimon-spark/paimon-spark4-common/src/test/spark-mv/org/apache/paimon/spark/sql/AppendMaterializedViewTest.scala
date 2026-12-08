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

class AppendMaterializedViewTest extends DataEvolutionMaterializedQueryTestBase {

  private val appendOptions = "'write-only' = 'true'"

  for (bucketed <- Seq(false, true)) {
    test(s"read only appended files for a projection with bucketed=$bucketed") {
      withTable("events", "pose_mv") {
        val options =
          if (bucketed) s"$appendOptions, 'bucket' = '2', 'bucket-key' = 'id'"
          else appendOptions
        sql(s"CREATE TABLE events (id INT, v INT) TBLPROPERTIES ($options)")
        val where = if (bucketed) "" else " WHERE id > 0"
        val definition = s"SELECT v + 1 AS n FROM events$where"
        createView(definition)
        checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])
        checkSourcePositions(targetSnapshot, Seq("events"))

        insertEvents("(1, 10)")
        val first = checkQueryRefresh("*", definition, Seq("events"))
        val source = table("events")
        assert(!source.coreOptions().rowTrackingEnabled())
        assert(!source.coreOptions().dataEvolutionEnabled())
        val oldFile = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
        insertEvents("(2, 20), (2, 20), (-1, 30)")
        val added = checkQueryRefreshWithoutFile("events", oldFile, definition)
        checkAnswer(
          sql("SELECT * FROM pose_mv"),
          Seq(Row(11), Row(21), Row(21)) ++ (if (bucketed) Seq(Row(31)) else Nil))
        assert(added.nextRowId() == first.nextRowId().longValue() + (if (bucketed) 3 else 2))
      }
    }
  }

  test("refresh through compaction and rebuild if an appended file has expired") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($appendOptions)")
      insertEvents("(1)")
      val definition = "SELECT id FROM events"
      createView(definition)
      val firstRow = targetSql("SELECT id, _ROW_ID FROM pose_mv").head()

      insertEvents("(2)")
      compactEvents()
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id = 1"), firstRow)

      insertEvents("(3)")
      val appended = checkQueryRefresh("*", definition, Seq("events"))
      compactEvents()
      val progress = checkQueryRefresh("*", definition, Seq("events"))
      assert(progress.id() == appended.id() + 1L)
      assert(progress.nextRowId() == appended.nextRowId())

      insertEvents("(4)")
      val source = table("events")
      val expiredFile = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
      compactEvents()
      val rebuilt = checkQueryRefreshWithoutFile("events", expiredFile, definition)
      assert(rebuilt.id() == progress.id() + 1L)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(2), Row(3), Row(4)))
    }
  }

  test("merge grouped counts, sums and extrema from new rows and the previous result") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (g INT, v INT) TBLPROPERTIES ($appendOptions)")
      insertEvents("(7, 10), (7, 10)")
      val source = table("events")
      val oldGroupFile = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
      insertEvents("(99, 15), (NULL, 2)")
      val definition =
        "SELECT g, COUNT(v) AS n, SUM(v) AS total, MIN(v) AS lo, MAX(v) AS hi FROM events GROUP BY g"
      createView(definition)
      val unchanged = targetSql("SELECT g, _ROW_ID FROM pose_mv WHERE g = 99").head()
      insertEvents("(7, 5), (7, 20), (8, NULL), (NULL, 9)")
      checkQueryRefreshWithoutFile("events", oldGroupFile, definition)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(
          Row(7, 4L, 45L, 5, 20),
          Row(8, 0L, null, null, null),
          Row(null, 2L, 11L, 2, 9),
          Row(99, 1L, 15L, 15, 15)))
      checkAnswer(targetSql("SELECT g, _ROW_ID FROM pose_mv WHERE g = 99"), unchanged)
    }
  }

  test("replay affected groups for average, distinct count and HAVING") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (v INT, g INT) PARTITIONED BY (g) TBLPROPERTIES ($appendOptions)")
      insertEvents("(8, 99), (10, 99)")
      val source = table("events")
      val unaffectedFile = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
      insertEvents("(10, 7), (10, 7), (50, 8)")
      val definition = """SELECT g, AVG(v) AS mean, COUNT(DISTINCT v) AS n
                         |FROM events GROUP BY g HAVING COUNT(*) > 1""".stripMargin
      createView(definition)
      insertEvents("(40, 7), (50, 8)")
      checkQueryRefreshWithoutFile("events", unaffectedFile, definition)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(7, 20.0, 2L), Row(8, 50.0, 1L), Row(99, 9.0, 2L)))
    }
  }

  test("add each new inner join pair once when both ordinary sources append") {
    withTable("events", "annotations", "pose_mv") {
      val schema = s"(k INT, tag INT, v INT) TBLPROPERTIES ($appendOptions)"
      sql(s"CREATE TABLE events $schema")
      sql(s"CREATE TABLE annotations $schema")
      insertEvents("(99, NULL, 100)")
      val left = table("events")
      val unrelated = deltaFiles(left, left.latestSnapshot().get()).head.fileName()
      insertEvents("(7, NULL, 10)")
      sql("INSERT INTO annotations VALUES (7, NULL, 20), (99, NULL, 200)")
      val definition = """SELECT e.k, e.v AS ev, a.v AS av FROM events e
                         |INNER JOIN annotations a ON e.k = a.k AND e.tag <=> a.tag""".stripMargin
      createView(definition)
      val first = targetSnapshot
      insertEvents("(7, NULL, 10), (NULL, NULL, 11)")
      sql("INSERT INTO annotations VALUES (7, NULL, 20), (NULL, NULL, 21)")
      val added = withUnavailableDataFile(left, unrelated) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        targetSnapshot
      }
      assert(checkQueryRefresh("*", definition, Seq("events", "annotations")).id() == added.id())
      assert(added.nextRowId() == first.nextRowId().longValue() + 3L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.fill(4)(Row(7, 10, 20)) :+ Row(99, 100, 200))
    }
  }

  test("apply retractions from a Data Evolution peer of an ordinary append source") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($appendOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT, v INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 7)")
      sql("INSERT INTO annotations VALUES (11, 7, 100), (12, 7, 120)")
      val definition = """SELECT e.id AS eid, a.id AS aid, a.v FROM events e
                         |INNER JOIN annotations a ON e.k = a.k""".stripMargin
      createView(definition)
      insertEvents("(2, 7)")
      deleteWithDv(11, "annotations")
      sql("UPDATE annotations SET v = 121 WHERE id = 12")
      checkQueryRefresh("*", definition, Seq("events", "annotations"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 12, 121), Row(2, 12, 121)))
    }
  }

  for (direction <- Seq("LEFT", "RIGHT", "FULL")) {
    test(s"refresh the first and last match of an ordinary $direction outer join") {
      withTable("events", "annotations", "pose_mv") {
        sql(s"CREATE TABLE events (k INT) TBLPROPERTIES ($appendOptions)")
        sql(s"""CREATE TABLE annotations (k INT, v INT, ds INT)
               |PARTITIONED BY (ds) TBLPROPERTIES ($appendOptions)""".stripMargin)
        insertEvents("(99)")
        val events = table("events")
        val unrelated = deltaFiles(events, events.latestSnapshot().get()).head.fileName()
        insertEvents("(7)")
        sql("INSERT INTO annotations VALUES (99, 100, 2)")
        val from =
          if (direction == "RIGHT") "annotations a RIGHT JOIN events e"
          else s"events e $direction JOIN annotations a"
        val definition = s"SELECT e.k, a.v FROM $from ON e.k = a.k"
        createView(definition)
        val sources = Seq("events", "annotations")
        val first = targetSnapshot
        checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(7, null), Row(99, 100)))

        sql("INSERT INTO annotations VALUES (7, 70, 1), (7, 70, 1)")
        val matched = withUnavailableDataFile(events, unrelated) {
          sql("REFRESH MATERIALIZED VIEW pose_mv")
          targetSnapshot
        }
        assert(checkQueryRefresh("*", definition, sources).id() == matched.id())
        assert(matched.nextRowId() == first.nextRowId().longValue() + 2L)
        checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(7, 70), Row(7, 70), Row(99, 100)))

        sql("ALTER TABLE annotations DROP PARTITION (ds = 1)")
        val unmatched = checkQueryRefresh("*", definition, sources)
        assert(unmatched.nextRowId() == matched.nextRowId().longValue() + 1L)
        checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(7, null), Row(99, 100)))
      }
    }
  }

  test("refresh an ordinary full outer join with an effective-date condition") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (k INT, sold_on INT) TBLPROPERTIES ($appendOptions)")
      sql(s"""CREATE TABLE annotations (k INT, valid_from INT, valid_to INT, ds INT)
             |PARTITIONED BY (ds) TBLPROPERTIES ($appendOptions)""".stripMargin)
      insertEvents("(7, 10)")
      sql("INSERT INTO annotations VALUES (7, 1, 10, 1)")
      val definition =
        """SELECT e.sold_on, a.valid_from FROM events e FULL OUTER JOIN annotations a
          |ON e.k = a.k AND e.sold_on >= a.valid_from AND e.sold_on < a.valid_to""".stripMargin
      val sources = Seq("events", "annotations")
      createView(definition)
      val first = targetSnapshot
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(10, null), Row(null, 1)))

      sql("INSERT INTO annotations VALUES (7, 10, 20, 2)")
      val matched = checkQueryRefresh("*", definition, sources)
      assert(matched.nextRowId() == first.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(10, 10), Row(null, 1)))

      sql("ALTER TABLE annotations DROP PARTITION (ds = 2)")
      val unmatched = checkQueryRefresh("*", definition, sources)
      assert(unmatched.nextRowId() == matched.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(10, null), Row(null, 1)))
    }
  }

  for (kind <- Seq("INNER", "LEFT SEMI", "LEFT ANTI")) {
    test(s"respect the extra ON condition when counting ordinary $kind join results") {
      withTable("events", "annotations", "pose_mv") {
        sql(s"CREATE TABLE events (k INT, v INT) TBLPROPERTIES ($appendOptions)")
        sql(s"CREATE TABLE annotations (k INT, v INT) TBLPROPERTIES ($appendOptions)")
        insertEvents("(7, 10)")
        sql("INSERT INTO annotations VALUES (7, 5)")
        val definition = s"""SELECT COUNT(*) AS n FROM events e $kind JOIN annotations a
                            |ON e.k = a.k AND (a.v = e.v OR a.v IS NULL)""".stripMargin
        createView(definition)
        val first = targetSnapshot
        sql("INSERT INTO annotations VALUES (7, 6)")
        val unchanged = checkQueryRefresh("*", definition, Seq("events", "annotations"))
        assert(unchanged.nextRowId() == first.nextRowId())
        sql("INSERT INTO annotations VALUES (7, NULL), (7, NULL)")
        val matched = checkQueryRefresh("*", definition, Seq("events", "annotations"))
        assert(matched.nextRowId() == unchanged.nextRowId().longValue() + 1L)
        val count = kind match {
          case "INNER" => 2L
          case "LEFT SEMI" => 1L
          case "LEFT ANTI" => 0L
        }
        checkAnswer(sql("SELECT * FROM pose_mv"), Row(count))
      }
    }
  }

  test("propagate ordinary outer join retractions through a three-table query") {
    withTable("events", "annotations", "regions", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, region INT) TBLPROPERTIES ($appendOptions)")
      sql(s"CREATE TABLE annotations (k INT, v INT) TBLPROPERTIES ($appendOptions)")
      sql(s"CREATE TABLE regions (id INT, label STRING) TBLPROPERTIES ($appendOptions)")
      insertEvents("(1, 7, 1), (2, 9, 2)")
      sql("INSERT INTO regions VALUES (1, 'east'), (2, 'west')")
      val definition =
        """SELECT e.id, a.v, r.label FROM events e LEFT JOIN annotations a ON e.k = a.k
          |JOIN regions r ON e.region = r.id""".stripMargin
      createView(definition)
      val first = targetSnapshot
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, null, "east"), Row(2, null, "west")))

      insertEvents("(3, 7, 3)")
      sql("INSERT INTO annotations VALUES (7, 70)")
      sql("INSERT INTO regions VALUES (3, 'north')")
      val updated = checkQueryRefresh("*", definition, Seq("events", "annotations", "regions"))
      assert(updated.nextRowId() == first.nextRowId().longValue() + 2L)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(1, 70, "east"), Row(2, null, "west"), Row(3, 70, "north")))
    }
  }

  test("refresh daily totals by region after fact appends, dimension changes and overwrite") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"""CREATE TABLE events (customer INT, amount INT, sold_at TIMESTAMP, ds INT)
             |PARTITIONED BY (ds) TBLPROPERTIES ($appendOptions)""".stripMargin)
      sql(s"CREATE TABLE annotations (id INT, region STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("""(1, 10, TIMESTAMP '2026-01-01 01:00:00', 1),
                     |(2, 15, TIMESTAMP '2026-01-01 22:00:00', 1),
                     |(3, 99, TIMESTAMP '2026-01-03 02:00:00', 3)""".stripMargin)
      sql("INSERT INTO annotations VALUES (1, 'east'), (2, 'east'), (3, 'north')")
      val definition =
        """SELECT date_trunc('DAY', e.sold_at) AS order_day, a.region,
          |SUM(e.amount) AS total FROM events e JOIN annotations a ON e.customer = a.id
          |GROUP BY date_trunc('DAY', e.sold_at), a.region""".stripMargin
      createView(definition)
      val unchanged = targetSql("SELECT region, _ROW_ID FROM pose_mv WHERE region = 'north'").head()
      val sources = Seq("events", "annotations")

      insertEvents("""(1, 20, TIMESTAMP '2026-01-01 08:00:00', 1),
                     |(2, 5, TIMESTAMP '2026-01-02 06:00:00', 2)""".stripMargin)
      checkQueryRefresh("*", definition, sources)
      checkAnswer(
        sql("SELECT region, total FROM pose_mv"),
        Seq(Row("east", 45L), Row("east", 5L), Row("north", 99L)))

      sql("UPDATE annotations SET region = 'west' WHERE id = 1")
      checkQueryRefresh("*", definition, sources)
      checkAnswer(sql("SELECT total FROM pose_mv WHERE region = 'west'"), Row(30L))

      sql("""INSERT OVERWRITE TABLE events PARTITION (ds = 1)
            |SELECT * FROM VALUES (2, 40, TIMESTAMP '2026-01-01 02:00:00')""".stripMargin)
      checkQueryRefresh("*", definition, sources)
      checkAnswer(
        sql("SELECT region, total FROM pose_mv"),
        Seq(Row("east", 40L), Row("east", 5L), Row("north", 99L)))
      checkAnswer(
        targetSql("SELECT region, _ROW_ID FROM pose_mv WHERE region = 'north'"),
        unchanged)
    }
  }

  test("refresh UNION ALL over two append sources without reading their unchanged rows") {
    withTable("events", "annotations", "pose_mv") {
      val schema = s"(v INT, p INT) PARTITIONED BY (p) TBLPROPERTIES ($appendOptions)"
      sql(s"CREATE TABLE events $schema")
      sql(s"CREATE TABLE annotations $schema")
      insertEvents("(9, 9)")
      val source = table("events")
      val unrelated = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
      insertEvents("(10, 1)")
      sql("INSERT INTO annotations VALUES (10, 1)")
      val peer = table("annotations")
      val unchangedPeerFile = deltaFiles(peer, peer.latestSnapshot().get()).head.fileName()
      val definition = "SELECT v FROM events UNION ALL SELECT v FROM annotations"
      createView(definition)
      val unchanged = targetSql("SELECT v, _ROW_ID FROM pose_mv WHERE v = 9").head()

      insertEvents("(10, 2)")
      withUnavailableDataFile(source, unrelated) {
        withUnavailableDataFile(peer, unchangedPeerFile) {
          sql("REFRESH MATERIALIZED VIEW pose_mv")
        }
      }
      val appended = targetSnapshot
      val sources = Seq("events", "annotations")
      assert(checkQueryRefresh("*", definition, sources).id() == appended.id())
      checkAnswer(sql("SELECT v FROM pose_mv"), Seq.fill(3)(Row(10)) :+ Row(9))

      sql("INSERT INTO annotations VALUES (10, 2)")
      checkQueryRefresh("*", definition, sources)
      checkAnswer(sql("SELECT v FROM pose_mv"), Seq.fill(4)(Row(10)) :+ Row(9))

      sql("INSERT OVERWRITE TABLE events PARTITION (p = 1) SELECT * FROM VALUES (11)")
      sql("ALTER TABLE annotations DROP PARTITION (p = 1)")
      checkQueryRefresh("*", definition, sources)
      checkAnswer(sql("SELECT v FROM pose_mv"), Seq(Row(9), Row(10), Row(10), Row(11)))
      checkAnswer(targetSql("SELECT v, _ROW_ID FROM pose_mv WHERE v = 9"), unchanged)
    }
  }

  test("maintain string DISTINCT after append partitions change") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (v STRING, p INT) PARTITIONED BY (p) TBLPROPERTIES ($appendOptions)")
      insertEvents("('common', 1), ('remove', 1), (NULL, 1)")
      insertEvents("('common', 2), ('Common', 2), (NULL, 2)")
      val definition = "SELECT DISTINCT v FROM events"
      createView(definition)
      val unchanged = targetSql("SELECT v, _ROW_ID FROM pose_mv WHERE v = 'common'").head()
      sql(
        "INSERT OVERWRITE TABLE events PARTITION (p = 1) SELECT * FROM VALUES ('new'), ('common ')")
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(
        sql("SELECT v FROM pose_mv"),
        Seq(Row("common"), Row("Common"), Row("common "), Row("new"), Row(null)))
      checkAnswer(targetSql("SELECT v, _ROW_ID FROM pose_mv WHERE v = 'common'"), unchanged)
    }
  }

  test("update an append scalar aggregate from added rows and partition retractions") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (v INT, p INT) PARTITIONED BY (p) TBLPROPERTIES ($appendOptions)")
      insertEvents("(10, 1), (NULL, 1)")
      val source = table("events")
      val oldFile = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
      val definition = "SELECT COUNT(*) AS n, COUNT(v) AS n_values, SUM(v) AS total FROM events"
      createView(definition)
      insertEvents("(20, 2)")
      checkQueryRefreshWithoutFile("events", oldFile, definition)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(3L, 2L, 30L))

      sql("ALTER TABLE events DROP PARTITION (p = 1)")
      sql("ALTER TABLE events DROP PARTITION (p = 2)")
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(0L, 0L, null))
    }
  }

  test("maintain an AVG-only group without rereading its previous source rows") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (g INT, v INT, enabled BOOLEAN, p INT)
             |PARTITIONED BY (p) TBLPROPERTIES ($appendOptions)""".stripMargin)
      insertEvents("(1, 10, true, 1), (1, NULL, true, 1), (2, NULL, true, 1), (2, 80, false, 1)")
      val source = table("events")
      val oldFile = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
      val definition = "SELECT g, AVG(v) FILTER (WHERE enabled) AS mean FROM events GROUP BY g"
      createView(definition)

      insertEvents("(1, 10, true, 2)")
      checkQueryRefreshWithoutFile("events", oldFile, definition)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 10.0), Row(2, null)))

      insertEvents("(1, 40, true, 3)")
      checkQueryRefreshWithoutFile("events", oldFile, definition)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 20.0), Row(2, null)))

      sql("ALTER TABLE events DROP PARTITION (p = 2)")
      checkQueryRefreshWithoutFile("events", oldFile, definition)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 25.0), Row(2, null)))
      sql("ALTER TABLE events DROP PARTITION (p = 1)")
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(1, 40.0))
    }
  }

  test("refresh AVG over ordinary joins whose global row product exceeds the replay bound") {
    withTable("events", "annotations", "regions", "pose_mv") {
      sql(s"CREATE TABLE events (k INT, v INT) TBLPROPERTIES ($appendOptions)")
      sql(s"CREATE TABLE annotations (k INT, region INT) TBLPROPERTIES ($appendOptions)")
      sql(s"CREATE TABLE regions (id INT) TBLPROPERTIES ($appendOptions)")
      sql("INSERT INTO events SELECT CAST(id % 1000 AS INT), 1 FROM range(17000)")
      sql("INSERT INTO annotations SELECT CAST(id AS INT), CAST(id % 4 AS INT) FROM range(1000)")
      sql("INSERT INTO regions VALUES (0), (1), (2), (3)")
      val events = table("events")
      val historical = deltaFiles(events, events.latestSnapshot().get()).head.fileName()
      val definition =
        """SELECT r.id, AVG(e.v) AS mean FROM events e JOIN annotations a ON e.k = a.k
          |LEFT JOIN regions r ON a.region = r.id GROUP BY r.id""".stripMargin
      createView(definition)
      val first = targetSnapshot

      insertEvents("(0, 9)")
      val updated = withUnavailableDataFile(events, historical) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        targetSnapshot
      }
      assert(
        checkQueryRefresh("*", definition, Seq("events", "annotations", "regions")).id() ==
          updated.id())
      assert(updated.nextRowId() == first.nextRowId().longValue() + 1L)
    }
  }

  test("keep the replay guard for duplicate null-safe keys in either ordinary snapshot") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (k INT, tag INT, v DECIMAL(37, 0)) TBLPROPERTIES ($appendOptions)")
      sql(s"""CREATE TABLE annotations (k INT, tag INT, ds INT)
             |PARTITIONED BY (ds) TBLPROPERTIES ($appendOptions)""".stripMargin)
      insertEvents("(1, NULL, 1), (1, NULL, 2), (1, NULL, 3), (2, NULL, 4), (3, 3, 5), (4, 4, 6)")
      sql("INSERT INTO annotations VALUES (1, NULL, 1), (2, NULL, 2), (3, 3, 2), (4, 4, 2)")
      val definition =
        """SELECT e.k, SUM(e.v) AS total FROM events e JOIN annotations a
          |ON e.k = a.k AND e.tag <=> a.tag GROUP BY e.k""".stripMargin
      createView(definition)
      val sources = Seq("events", "annotations")
      val first = targetSnapshot

      insertEvents("(2, NULL, 5)")
      val unique = checkQueryRefresh("*", definition, sources)
      assert(unique.nextRowId() == first.nextRowId().longValue() + 1L)

      sql("INSERT INTO annotations VALUES (1, NULL, 1)")
      val duplicate = checkQueryRefresh("*", definition, sources)
      assert(duplicate.nextRowId() == unique.nextRowId().longValue() + 4L)

      sql("INSERT OVERWRITE TABLE annotations PARTITION (ds = 1) SELECT 1, CAST(NULL AS INT)")
      val deduplicated = checkQueryRefresh("*", definition, sources)
      assert(deduplicated.nextRowId() == duplicate.nextRowId().longValue() + 4L)
    }
  }

  test("refresh every appended, overwritten or dropped partition with a projection filter") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, p INT) PARTITIONED BY (p) TBLPROPERTIES ($appendOptions)")
      insertEvents("(90, 9)")
      val source = table("events")
      val unrelated = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
      insertEvents("(10, 1), (20, 2), (30, 3)")
      val definition = "SELECT p, id + 1 AS n FROM events WHERE p >= 1 AND id > 0"
      createView(definition)
      val unchanged = targetSql("SELECT p, _ROW_ID FROM pose_mv WHERE p = 9").head()
      sql("INSERT OVERWRITE TABLE events PARTITION (p = 1) SELECT * FROM VALUES (11), (11), (-1)")
      insertEvents("(21, 2), (40, 4)")
      sql("ALTER TABLE events DROP PARTITION (p = 3)")
      checkQueryRefreshWithoutFile("events", unrelated, definition)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(1, 12), Row(1, 12), Row(2, 21), Row(2, 22), Row(4, 41), Row(9, 91)))
      checkAnswer(targetSql("SELECT p, _ROW_ID FROM pose_mv WHERE p = 9"), unchanged)
    }
  }

  test("replay affected groups across source partitions after overwrite") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (v INT, k INT, p INT) PARTITIONED BY (p) TBLPROPERTIES ($appendOptions)")
      insertEvents("(7, 9, 3)")
      val source = table("events")
      val unrelated = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
      insertEvents("(10, 1, 1), (20, 2, 1), (90, 1, 2)")
      val definition = "SELECT k, AVG(v) AS mean, COUNT(DISTINCT v) AS n FROM events GROUP BY k"
      createView(definition)
      sql(
        "INSERT OVERWRITE TABLE events PARTITION (p = 1) SELECT * FROM VALUES (30, 1), (30, 1), (5, 3)")
      checkQueryRefreshWithoutFile("events", unrelated, definition)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(1, 50.0, 2L), Row(3, 5.0, 1L), Row(9, 7.0, 1L)))
    }
  }

  test("retract and add matching pairs across partitions when both join sources overwrite") {
    withTable("events", "annotations", "pose_mv") {
      val schema = s"(k INT, v INT, p INT) PARTITIONED BY (p) TBLPROPERTIES ($appendOptions)"
      sql(s"CREATE TABLE events $schema")
      sql(s"CREATE TABLE annotations $schema")
      insertEvents("(99, 14, 99)")
      val left = table("events")
      val unrelated = deltaFiles(left, left.latestSnapshot().get()).head.fileName()
      insertEvents("(7, 10, 1), (8, 11, 1), (7, 12, 2), (6, 13, 2)")
      sql(
        "INSERT INTO annotations VALUES (7, 20, 1), (6, 21, 1), (7, 22, 3), (8, 23, 3), (99, 24, 88)")
      val definition = """SELECT e.k, e.v AS ev, a.v AS av FROM events e
                         |INNER JOIN annotations a ON e.k = a.k""".stripMargin
      createView(definition)
      sql(
        "INSERT OVERWRITE TABLE events PARTITION (p = 1) SELECT * FROM VALUES (7, 30), (7, 30), (9, 31)")
      sql(
        "INSERT OVERWRITE TABLE annotations PARTITION (p = 3) SELECT * FROM VALUES (7, 40), (9, 41)")
      val refreshed = withUnavailableDataFile(left, unrelated) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        targetSnapshot
      }
      assert(
        checkQueryRefresh("*", definition, Seq("events", "annotations")).id() == refreshed.id())
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(7, 12, 20), Row(7, 12, 40), Row(6, 13, 21), Row(9, 31, 41), Row(99, 14, 24)) ++
          Seq.fill(2)(Row(7, 30, 20)) ++ Seq.fill(2)(Row(7, 30, 40))
      )
    }
  }

  test("refresh partitions affected by overwrite and deletion-vector changes") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, p INT) PARTITIONED BY (p)
             |TBLPROPERTIES ($appendOptions, 'deletion-vectors.enabled' = 'true')""".stripMargin)
      insertEvents("(2, 2)")
      val source = table("events")
      val unrelated = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
      insertEvents("(1, 1)")
      val definition = "SELECT id, p FROM events"
      createView(definition)
      sql("INSERT OVERWRITE TABLE events PARTITION (p = 1) SELECT * FROM VALUES (3), (4)")
      checkQueryRefreshWithoutFile("events", unrelated, definition)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(2, 2), Row(3, 1), Row(4, 1)))
      deleteWithDv(3)
      checkQueryRefreshWithoutFile("events", unrelated, definition)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(2, 2), Row(4, 1)))
    }
  }

  test("retry a failed refresh without advancing the source position") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($appendOptions)")
      insertEvents("(1)")
      val definition = "SELECT id FROM events"
      createView(definition)
      val previous = targetSnapshot
      insertEvents("(2)")
      val source = table("events")
      val missing = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
      withUnavailableDataFile(source, missing) {
        intercept[Exception](sql("REFRESH MATERIALIZED VIEW pose_mv"))
        assert(targetSnapshot.id() == previous.id())
        assert(targetSnapshot.refreshState() == previous.refreshState())
        checkAnswer(sql("SELECT * FROM pose_mv"), Row(1))
      }
      val retried = checkQueryRefresh("*", definition, Seq("events"))
      assert(retried.id() == previous.id() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1), Row(2)))
    }
  }

  test("reject a LIMIT over an ordinary append source during creation") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($appendOptions)")
      val error =
        intercept[IllegalArgumentException](createView("SELECT id FROM events LIMIT 1"))
      assert(error.getMessage.contains("ordinary Append table"))
      assert(!spark.catalog.tableExists("pose_mv"))
    }
  }

  test("require equality across both inputs of an ordinary join") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (k INT) TBLPROPERTIES ($appendOptions)")
      sql(s"CREATE TABLE annotations (k INT) TBLPROPERTIES ($appendOptions)")
      val error = intercept[IllegalArgumentException] {
        createView("SELECT e.k FROM events e LEFT JOIN annotations a ON e.k = a.k OR e.k > a.k")
      }
      assert(error.getMessage.contains("same-type scalar equality"))
      assert(!spark.catalog.tableExists("pose_mv"))
    }
  }

  private def compactEvents(): Unit = {
    sql("CALL sys.compact(table => 'events', options => 'compaction.min.file-num=2')")
    assert(table("events").latestSnapshot().get().commitKind() == Snapshot.CommitKind.COMPACT)
  }
}
