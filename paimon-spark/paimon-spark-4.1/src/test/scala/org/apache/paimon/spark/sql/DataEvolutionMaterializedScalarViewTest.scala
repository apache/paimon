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
import org.apache.paimon.catalog.Identifier
import org.apache.paimon.fs.Path
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.utils.{ExceptionUtils, Range}

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row

import java.math.{BigDecimal => JBigDecimal}
import java.util.Collections

import scala.collection.JavaConverters._

class DataEvolutionMaterializedScalarViewTest extends PaimonSparkTestBase {

  private val dataEvolutionProperties =
    "TBLPROPERTIES ('data-evolution.enabled'='true', 'row-tracking.enabled'='true', " +
      "'deletion-vectors.enabled'='true', 'write-only'='true')"

  private val wideKey =
    "CONCAT_WS('', TRANSFORM(SEQUENCE(1, 20000), n -> SHA2(CAST(n AS STRING), 256)))"

  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.driver.maxResultSize", "512k")

  test("bootstrap a snapshotless source and maintain SQL null semantics") {
    withTable("events", "scalar_mv") {
      createEvents()
      val query =
        "SELECT COUNT(*) AS n, COUNT(v) AS seen, SUM(v) AS total, AVG(v) AS mean FROM events"
      val initial = createAndCheck(query)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(0L, 0L, null, null))

      sql("INSERT INTO events VALUES (1, NULL, true, NULL, 0), (2, 20, true, 1, 0)")
      val first = refreshAndCheck(query, initial)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(2L, 1L, 20L, 20.0))

      sql("UPDATE events SET v = 10 WHERE id = 1")
      val updated = refreshAndCheck(query, first)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(2L, 2L, 30L, 15.0))

      sql("DELETE FROM events WHERE id = 1 OR id = 2")
      val cleared = refreshAndCheck(query, updated)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(0L, 0L, null, null))
      sql("REFRESH MATERIALIZED VIEW scalar_mv")
      assert(checkProgress().id() == cleared.id())
    }
  }

  Seq(false, true).foreach {
    firstWrite =>
      val phase = if (firstWrite) "after the first filtered-out write" else "without a snapshot"
      test(s"refresh a schema-dependent scalar result $phase") {
        withTable("events", "scalar_mv") {
          sql(s"""CREATE TABLE events (v INT, replacement BIGINT, region STRING)
                 |PARTITIONED BY (region) $dataEvolutionProperties""".stripMargin)
          val query =
            "SELECT COUNT(*) AS n, typeof(MAX(v)) AS field_type FROM events WHERE region = 'kept'"
          val initial = createAndCheck(query)
          checkAnswer(sql("SELECT * FROM scalar_mv"), Row(0L, "int"))

          sql("ALTER TABLE events RENAME COLUMN v TO old_v")
          sql("ALTER TABLE events RENAME COLUMN replacement TO v")
          if (firstWrite) {
            sql("INSERT INTO events VALUES (7, 9, 'excluded')")
          }
          refreshAndCheck(query, initial)
          checkAnswer(sql("SELECT * FROM scalar_mv"), Row(0L, "bigint"))
        }
      }
  }

  test("refresh a schema-dependent HAVING result without a source snapshot") {
    withTable("events", "scalar_mv") {
      sql(s"""CREATE TABLE events (v DECIMAL(9, 2), replacement INT) $dataEvolutionProperties""")
      val query =
        """SELECT COUNT(*) AS n, typeof(SUM(v)) AS field_type
          |FROM events HAVING COUNT(*) >= 0""".stripMargin
      val initial = createAndCheck(query)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(0L, "decimal(19,2)"))

      sql("ALTER TABLE events RENAME COLUMN v TO old_v")
      sql("ALTER TABLE events RENAME COLUMN replacement TO v")
      refreshAndCheck(query, initial)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(0L, "bigint"))
    }
  }

  test("refresh scalar aggregates after a DV deletion") {
    withTable("events", "scalar_mv") {
      createEvents()
      sql("""INSERT INTO events
            |SELECT CAST(id AS INT), CAST(id * 10 AS INT), true, 1, 0 FROM range(1, 4, 1, 1)
            |""".stripMargin)
      sql("INSERT INTO events VALUES (9, 1000, true, 1, 0)")
      val query = "SELECT COUNT(*) AS n, SUM(v) AS total, AVG(v) AS mean FROM events"
      val initial = createAndCheck(query)
      val index = table("events").snapshotManager().latestSnapshot().indexManifest()

      sql("DELETE FROM events WHERE id = 2")
      assert(table("events").snapshotManager().latestSnapshot().indexManifest() != index)
      refreshAndCheck(query, initial)
      checkAnswer(sql("SELECT n, total FROM scalar_mv"), Row(3L, 1040L))
    }
  }

  test("advance source progress when AVG is unchanged or HAVING hides its result") {
    withTable("events", "scalar_mv") {
      createEvents()
      val query =
        """SELECT AVG(v) AS mean FROM events WHERE enabled
          |HAVING COUNT(marker) > 0""".stripMargin
      val empty = createAndCheck(query)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Seq.empty)

      sql("INSERT INTO events VALUES (1, 1, true, 1, 0)")
      val first = refreshAndCheck(query, empty)
      sql("INSERT INTO events VALUES (2, 1, true, NULL, 0)")
      val same = refreshAndCheck(query, first)

      sql("UPDATE events SET v = 3 WHERE id = 1")
      val updated = refreshAndCheck(query, same)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(2.0))

      sql("UPDATE events SET marker = NULL WHERE id = 1")
      val hidden = refreshAndCheck(query, updated)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Seq.empty)

      sql("UPDATE events SET marker = 5 WHERE id = 2")
      val visible = refreshAndCheck(query, hidden)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(2.0))
      sql("UPDATE events SET enabled = false WHERE id = 1")
      refreshAndCheck(query, visible)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(1.0))
    }
  }

  test("maintain aggregate FILTER dependencies and skip changes to unused columns") {
    withTable("events", "scalar_mv") {
      createEvents()
      sql("INSERT INTO events VALUES (1, 10, true, 1, 0), (2, 30, true, NULL, 0)")
      val query =
        """SELECT COUNT(*) FILTER (WHERE marker IS NULL) AS missing,
          |SUM(v) FILTER (WHERE enabled) + 1 AS total,
          |AVG(v) FILTER (WHERE marker IS NOT NULL) AS mean FROM events""".stripMargin
      val initial = createAndCheck(query)

      sql("UPDATE events SET marker = 1 WHERE id = 2")
      val changed = refreshAndCheck(query, initial)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(0L, 41L, 20.0))

      sql("UPDATE events SET unrelated = 1 WHERE id = 1")
      val progressOnly = refreshAndCheck(query, changed)
      assert(progressOnly.nextRowId() == changed.nextRowId())
    }
  }

  test("advance only source progress for changes excluded by WHERE") {
    withTable("events", "scalar_mv") {
      sql(s"""CREATE TABLE events (v INT, region STRING) PARTITIONED BY (region)
             |$dataEvolutionProperties""".stripMargin)
      sql("INSERT INTO events VALUES (7, 'kept')")
      val query = "SELECT SUM(v) AS total FROM events WHERE region = 'kept'"
      val initial = createAndCheck(query)

      sql("INSERT INTO events VALUES (20, 'excluded')")
      val refreshed = refreshAndCheck(query, initial)
      assert(refreshed.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(7L))
    }
  }

  test("evaluate aggregate operands only when FILTER accepts their row") {
    withTable("events", "scalar_mv") {
      createEvents()
      sql("""INSERT INTO events VALUES (1, 0, false, 1, 0), (2, 2, true, 1, 0),
            |(3, 4, true, 1, 0)""".stripMargin)
      val query = "SELECT SUM(10 DIV v) FILTER (WHERE enabled) AS total FROM events"
      val initial = createAndCheck(query)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(7L))

      sql("UPDATE events SET enabled = false WHERE id = 2")
      refreshAndCheck(query, initial)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(2L))
    }
  }

  test("use Spark's original evaluation when HAVING rejects a failing projection") {
    withTable("events", "scalar_mv") {
      createEvents()
      sql("INSERT INTO events VALUES (1, 0, true, 1, 0)")
      val query =
        "SELECT SUM(v) / COUNT(NULL) AS ratio FROM events HAVING COUNT(NULL) > 0"
      val initial = createAndCheck(query)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Seq.empty)

      sql("INSERT INTO events VALUES (2, 1, true, 1, 0)")
      refreshAndCheck(query, initial)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Seq.empty)
    }
  }

  test("retain aggregate pushdown for optimized predicates with HAVING") {
    val conditions = Seq(
      "region = 'kept'",
      "region = CONCAT('ke', 'pt')",
      "region LIKE 'kep%'",
      "CAST(region AS STRING) = 'kept'",
      "region = 'kept' AND ABS(1) = 1")
    conditions.foreach {
      condition =>
        withTable("events", "scalar_mv") {
          sql(s"""CREATE TABLE events (id INT, region STRING) PARTITIONED BY (region)
                 |$dataEvolutionProperties""".stripMargin)
          sql("INSERT INTO events VALUES (1, 'kept'), (2, 'excluded')")
          val query =
            s"""SELECT CAST(CONCAT(CAST(COUNT(*) AS STRING), 'x') AS INT) AS result
               |FROM events WHERE $condition HAVING COUNT(*) > 1""".stripMargin
          val initial = createAndCheck(query)
          checkAnswer(sql("SELECT * FROM scalar_mv"), Seq.empty)

          sql("INSERT INTO events VALUES (3, 'kept')")
          val expected = intercept[Exception](sql(query).collect())
          assert(expected.getMessage.contains("CAST_INVALID_INPUT"))
          val failure = intercept[Exception](sql("REFRESH MATERIALIZED VIEW scalar_mv"))
          assert(failure.getMessage.contains("CAST_INVALID_INPUT"))
          assert(table("scalar_mv").snapshotManager().latestSnapshot().id() == initial.id())
        }
    }
  }

  test("evaluate signed-zero partition equality in Spark") {
    withTable("events", "scalar_mv") {
      sql(s"""CREATE TABLE events (id INT, v DOUBLE, p DOUBLE) PARTITIONED BY (p)
             |$dataEvolutionProperties""".stripMargin)
      sql("INSERT INTO events VALUES (1, 10.0D, -0.0D)")
      sql("INSERT INTO events VALUES (2, 20.0D, 0.0D)")
      sql("""CREATE MATERIALIZED VIEW scalar_mv AS
            |SELECT SUM(v) AS total FROM events WHERE p = 0.0D""".stripMargin)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(30.0))
      val initial = checkProgress()

      sql("UPDATE events SET v = 15.0D WHERE id = 1")
      sql("REFRESH MATERIALIZED VIEW scalar_mv")
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(35.0))
      assert(checkProgress().id() == initial.id() + 1L)
    }
  }

  test("push null checks on floating-point partitions without comparing values") {
    withTable("events", "scalar_mv") {
      sql(s"""CREATE TABLE events (id INT, p DOUBLE) PARTITIONED BY (p)
             |$dataEvolutionProperties""".stripMargin)
      sql("INSERT INTO events VALUES (1, NULL), (2, 0.0D)")
      val query =
        """SELECT CAST(CONCAT(CAST(COUNT(*) AS STRING), 'x') AS INT) AS result
          |FROM events WHERE p IS NULL HAVING COUNT(*) > 1""".stripMargin
      createAndCheck(query)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Seq.empty)
    }
  }

  test("skip an unused aggregate expression during refresh") {
    withTable("events", "scalar_mv") {
      createEvents()
      sql("INSERT INTO events VALUES (1, 2, true, 1, 0)")
      val query =
        """SELECT COUNT(*) AS n, CASE WHEN FALSE THEN
          |  SUM(IF(v = 0, CAST(raise_error('unused') AS INT), v))
          |  ELSE 0L END AS filler FROM events""".stripMargin
      val initial = createAndCheck(query)
      sql("INSERT INTO events VALUES (2, 0, true, 1, 0)")
      refreshAndCheck(query, initial)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(2L, 0L))
    }
  }

  test("write a wide scalar projection within the Spark driver result limit") {
    withTable("events", "scalar_mv") {
      createEvents()
      sql("INSERT INTO events VALUES (1, 50000, true, 1, 0)")
      val query =
        """SELECT concat_ws('', transform(sequence(1, CAST(SUM(v) AS INT)),
          |  x -> sha2(CAST(x AS STRING), 256))) AS payload FROM events""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW scalar_mv AS $query")
      checkAnswer(sql("SELECT length(payload) FROM scalar_mv"), Row(3200000))
      val initial = checkProgress()

      sql("UPDATE events SET v = 51000 WHERE id = 1")
      sql("REFRESH MATERIALIZED VIEW scalar_mv")
      checkAnswer(sql("SELECT length(payload) FROM scalar_mv"), Row(3264000))
      val updated = checkProgress()
      assert(updated.id() == initial.id() + 1L)
    }
  }

  test("recompute BIGINT sums near the accumulator limit") {
    withTable("events", "scalar_mv") {
      createEvents("BIGINT")
      sql("INSERT INTO events VALUES (1, 9223372036854775797L, true, 1, 0)")
      val query = "SELECT SUM(v) AS total FROM events"
      val initial = createAndCheck(query)

      sql("INSERT INTO events VALUES (2, -20, true, 1, 0)")
      val overflowRisk = refreshAndCheck(query, initial)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(Long.MaxValue - 30L))

      sql("DELETE FROM events WHERE id = 1")
      val recovered = refreshAndCheck(query, overflowRisk)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(-20L))

      sql("INSERT INTO events VALUES (3, 2, true, 1, 0)")
      refreshAndCheck(query, recovered)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(-18L))
    }
  }

  test("maintain exact decimal sums and preserve Spark decimal AVG rounding") {
    withTable("events", "scalar_mv", "mean_mv") {
      createEvents("DECIMAL(10,2)")
      sql("""INSERT INTO events
            |SELECT CAST(id AS INT), IF(id = 0, 0.07, 0.00), true, 1, 0
            |FROM range(0, 160, 1, 1)
            |""".stripMargin)
      val query = "SELECT SUM(v) AS total FROM events"
      val initial = createAndCheck(query)
      val meanQuery = "SELECT AVG(v) AS mean FROM events"
      sql(s"CREATE MATERIALIZED VIEW mean_mv AS $meanQuery")
      checkAnswer(sql("SELECT * FROM mean_mv"), Row(new JBigDecimal("0.000437")))
      checkProgress("mean_mv")

      sql("UPDATE events SET v = 0.08 WHERE id = 0")
      refreshAndCheck(query, initial)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(new JBigDecimal("0.08")))
      sql("REFRESH MATERIALIZED VIEW mean_mv")
      checkAnswer(sql("SELECT * FROM mean_mv"), sql(meanQuery).collect().toSeq)
      checkProgress("mean_mv")
    }
  }

  test("refresh from the current snapshot when a historical data file is unavailable") {
    withTable("events", "scalar_mv") {
      createEvents()
      sql("INSERT INTO events VALUES (1, 3, true, 1, 0)")
      val query = "SELECT COUNT(*) AS n, SUM(v) AS total FROM events"
      val initial = createAndCheck(query)
      val source = table("events")
      val oldFile = fileAtRowId(source, 0L)
      sql("INSERT OVERWRITE TABLE events VALUES (2, 9, true, 1, 0)")

      withUnavailableFile(source, oldFile) {
        sql("REFRESH MATERIALIZED VIEW scalar_mv")
      }
      checkResult(query)
      val rebuilt = checkProgress()
      assert(rebuilt.id() == initial.id() + 1L)
    }
  }

  test("leave no staged files when the refresh committer cannot open") {
    withTable("events", "scalar_mv") {
      createEvents()
      sql("INSERT INTO events VALUES (1, 10, true, 1, 0)")
      val query = "SELECT SUM(v) AS total FROM events"
      val initial = createAndCheck(query)
      val target = table("scalar_mv")
      def dataFiles: Set[Path] =
        target
          .fileIO()
          .listFiles(target.location(), true)
          .map(_.getPath)
          .filter(_.getName.startsWith("data-"))
          .toSet
      val files = dataFiles
      sql("INSERT INTO events VALUES (2, 20, true, 1, 0)")

      sql(
        "ALTER TABLE scalar_mv SET TBLPROPERTIES ('commit.callbacks'='example.AbsentCommitCallback')")
      val failure = intercept[Exception](sql("REFRESH MATERIALIZED VIEW scalar_mv"))
      assert(ExceptionUtils.findThrowable(failure, classOf[ClassNotFoundException]).isPresent)
      assert(dataFiles == files)
      val unchanged = table("scalar_mv").snapshotManager().latestSnapshot()
      assert(unchanged.id() == initial.id())
      assert(unchanged.refreshState() == initial.refreshState())

      sql("ALTER TABLE scalar_mv UNSET TBLPROPERTIES ('commit.callbacks')")
      refreshAndCheck(query, initial)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(30L))
    }
  }

  test("refresh scalar extrema through duplicate DV deletions and null transitions") {
    withTable("events", "scalar_mv") {
      createEvents()
      val query = "SELECT MIN(v) AS low, MAX(v) AS high FROM events"
      val empty = createAndCheck(query)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(null, null))

      sql("""INSERT INTO events
            |SELECT CAST(id AS INT), CASE id WHEN 1 THEN 5 WHEN 2 THEN 10 ELSE 50 END,
            |true, 1, 0 FROM range(1, 4, 1, 1)
            |""".stripMargin)
      sql("INSERT INTO events VALUES (4, 5, true, 1, 0), (5, NULL, true, 1, 0)")
      val initial = refreshAndCheck(query, empty)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(5, 50))

      val source = table("events")
      val index = source.snapshotManager().latestSnapshot().indexManifest()
      sql("DELETE FROM events WHERE id = 1")
      assert(table("events").snapshotManager().latestSnapshot().indexManifest() != index)
      val duplicate = refreshAndCheck(query, initial)

      sql("DELETE FROM events WHERE id = 4")
      val replacement = refreshAndCheck(query, duplicate)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(10, 50))

      sql("UPDATE events SET v = -2 WHERE id = 3")
      val moved = refreshAndCheck(query, replacement)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(-2, 10))

      sql("DELETE FROM events WHERE id = 2 OR id = 3")
      refreshAndCheck(query, moved)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(null, null))
    }
  }

  test("refresh filtered extrema with guarded operands and HAVING") {
    withTable("events", "scalar_mv") {
      createEvents()
      sql("""INSERT INTO events VALUES (1, 0, false, 1, 0), (2, 2, true, 1, 0),
            |(3, 4, true, 1, 0), (4, 1, true, NULL, 0)""".stripMargin)
      val query =
        """SELECT MAX(10 DIV v) FILTER (WHERE enabled) AS high
          |FROM events WHERE marker IS NOT NULL HAVING COUNT(*) > 0""".stripMargin
      val initial = createAndCheck(query)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(5L))

      sql("UPDATE events SET enabled = false WHERE id = 2")
      val filtered = refreshAndCheck(query, initial)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(2L))

      sql("DELETE FROM events WHERE marker IS NOT NULL")
      val hidden = refreshAndCheck(query, filtered)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Seq.empty)
      sql("UPDATE events SET marker = 1 WHERE id = 4")
      refreshAndCheck(query, hidden)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(10L))
    }
  }

  test("refresh bigint, decimal, date, and boolean extrema") {
    withTable("events", "scalar_mv") {
      sql(
        s"""CREATE TABLE events (id INT, v BIGINT, amount DECIMAL(38, 20), day DATE, active BOOLEAN)
           |$dataEvolutionProperties""".stripMargin)
      sql("""INSERT INTO events VALUES
            |(1, -9223372036854775808L, -999999999999999999.00000000000000000001,
            |DATE '1969-12-31', false),
            |(2, 1L, 0.00000000000000000001, DATE '2025-01-01', true)""".stripMargin)
      val query =
        """SELECT MIN(v) AS low, MIN(amount) AS low_amount, MAX(amount) AS high_amount,
          |MIN(day) AS first_day, MAX(active) AS any_active FROM events""".stripMargin
      val initial = createAndCheck(query)

      sql("UPDATE events SET active = false WHERE id = 2")
      val boolean = refreshAndCheck(query, initial)
      checkAnswer(
        sql("SELECT low, low_amount, any_active FROM scalar_mv"),
        Row(Long.MinValue, new JBigDecimal("-999999999999999999.00000000000000000001"), false))
      sql("DELETE FROM events WHERE id = 1")
      refreshAndCheck(query, boolean)
      checkAnswer(
        sql("SELECT low, low_amount, first_day FROM scalar_mv"),
        Row(1L, new JBigDecimal("0.00000000000000000001"), java.sql.Date.valueOf("2025-01-01")))
    }
  }

  test("rebuild scalar string extrema without collecting their values on the driver") {
    withTable("events", "scalar_mv") {
      createEvents("STRING")
      sql(s"INSERT INTO events SELECT 1, CONCAT('a', $wideKey), true, 1, 0")
      sql("CREATE MATERIALIZED VIEW scalar_mv AS SELECT MAX(v) AS high FROM events")
      val initial = checkProgress()
      checkAnswer(sql("SELECT LENGTH(high) FROM scalar_mv"), Row(1280001))

      sql("INSERT INTO events VALUES (2, 'z', true, 1, 0)")
      sql("REFRESH MATERIALIZED VIEW scalar_mv")
      val refreshed = checkProgress()
      assert(refreshed.id() == initial.id() + 1L)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row("z"))
    }
  }

  test("count distinct tuples with FILTER and DV duplicate removal") {
    withTable("events", "scalar_mv") {
      createEvents()
      sql("""INSERT INTO events
            |SELECT CAST(id AS INT), CASE WHEN id < 3 THEN 2 ELSE 3 END, true, 1, 0
            |FROM range(1, 4, 1, 1)""".stripMargin)
      sql("INSERT INTO events VALUES (4, 2, true, NULL, 0), (5, 9, false, 1, 0)")
      sql("INSERT INTO events VALUES (6, 100, true, 100, 0)")
      val query =
        """SELECT COUNT(DISTINCT v, marker) FILTER (WHERE enabled) AS pairs,
          |COUNT(DISTINCT v) FILTER (WHERE enabled) AS values_seen
          |FROM events HAVING COUNT(*) > 0""".stripMargin
      val initial = createAndCheck(query)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(3L, 3L))
      val index = table("events").snapshotManager().latestSnapshot().indexManifest()

      sql("DELETE FROM events WHERE id = 1")
      assert(table("events").snapshotManager().latestSnapshot().indexManifest() != index)
      val duplicate = refreshAndCheck(query, initial)

      sql("DELETE FROM events WHERE id = 2")
      val removed = refreshAndCheck(query, duplicate)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(2L, 3L))

      sql("UPDATE events SET marker = 10 WHERE id = 4")
      refreshAndCheck(query, removed)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(3L, 3L))
    }
  }

  test("refresh distinct scalar counts with a distributed key set") {
    withTable("events", "scalar_mv") {
      createEvents()
      sql("""INSERT INTO events
            |SELECT CAST(id AS INT), CAST(id AS INT), true, 1, 0 FROM range(1, 193, 1, 1)
            |""".stripMargin)
      val query = "SELECT COUNT(DISTINCT v) AS n, MIN(v) AS low, SUM(id) AS total FROM events"
      val initial = createAndCheck(query)
      sql("""INSERT INTO events
            |SELECT CAST(id + 1000 AS INT), CAST(id AS INT), true, 1, 0
            |FROM range(1, 257, 1, 1)""".stripMargin)
      val appended = refreshAndCheck(query, initial)
      checkAnswer(sql("SELECT n, low FROM scalar_mv"), Row(256L, 1))

      sql("DELETE FROM events WHERE id > 1000")
      refreshAndCheck(query, appended)
      checkAnswer(sql("SELECT n, low FROM scalar_mv"), Row(192L, 1))
    }
  }

  test("count distinct floating point keys using Spark equality") {
    withTable("events", "scalar_mv") {
      createEvents("DOUBLE")
      sql("INSERT INTO events VALUES (1, -0.0D, true, 1, 0), (2, double('NaN'), true, 1, 0)")
      val query = "SELECT COUNT(DISTINCT v) AS n FROM events"
      val initial = createAndCheck(query)
      sql("INSERT INTO events VALUES (3, 0.0D, true, 1, 0), (4, double('NaN'), true, 1, 0)")
      val same = refreshAndCheck(query, initial)

      sql("DELETE FROM events WHERE id = 1 OR id = 4")
      val duplicates = refreshAndCheck(query, same)
      sql("DELETE FROM events WHERE id = 2")
      refreshAndCheck(query, duplicates)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(1L))
    }
  }

  test("count wide distinct keys within the Spark driver result limit") {
    withTable("events", "scalar_mv") {
      createEvents("STRING")
      sql(s"INSERT INTO events SELECT 1, CONCAT('a', $wideKey), true, 1, 0")
      val query = "SELECT COUNT(DISTINCT v) AS n FROM events"
      val initial = createAndCheck(query)

      sql(s"INSERT INTO events SELECT 2, CONCAT('a', $wideKey), true, 1, 0")
      val duplicate = refreshAndCheck(query, initial)
      sql(s"INSERT INTO events SELECT 3, CONCAT('b', $wideKey), true, 1, 0")
      refreshAndCheck(query, duplicate)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(2L))
    }
  }

  test("match non-null distinct tuples containing a nested floating point key") {
    withTable("events", "scalar_mv") {
      sql(s"CREATE TABLE events (id INT, obj STRUCT<a: DOUBLE, b: INT>) $dataEvolutionProperties")
      sql("INSERT INTO events VALUES (1, STRUCT(-0.0D, 1))")
      val query = "SELECT COUNT(DISTINCT obj, 1) AS n FROM events"
      val initial = createAndCheck(query)
      sql("INSERT INTO events VALUES (2, STRUCT(0.0D, 1))")
      val duplicate = refreshAndCheck(query, initial)
      sql("INSERT INTO events VALUES (3, STRUCT(CAST(NULL AS DOUBLE), 2)), (4, NULL)")
      refreshAndCheck(query, duplicate)
      checkAnswer(sql("SELECT * FROM scalar_mv"), Row(2L))
    }
  }

  test("preserve native Spark errors for computed DISTINCT inputs under FILTER") {
    withTable("events", "scalar_mv") {
      createEvents("STRING")
      sql("INSERT INTO events VALUES (1, '10', true, 1, 0)")
      val query =
        "SELECT COUNT(DISTINCT CAST(v AS INT)) FILTER (WHERE enabled) AS n FROM events"
      val initial = createAndCheck(query)

      sql("INSERT INTO events VALUES (2, 'invalid', false, 1, 0)")
      val native = intercept[Exception](sql(query).collect())
      val refresh = intercept[Exception](sql("REFRESH MATERIALIZED VIEW scalar_mv"))
      assert(native.getMessage.contains("CAST_INVALID_INPUT"))
      assert(refresh.getMessage.contains("CAST_INVALID_INPUT"))
      assert(table("scalar_mv").snapshotManager().latestSnapshot().id() == initial.id())
    }
  }

  test("reject unsupported scalar aggregate functions and DISTINCT qualifiers") {
    withTable("events", "scalar_mv") {
      createEvents()
      Seq("SUM(DISTINCT v)", "MIN(DISTINCT v)", "FIRST(v)").foreach {
        aggregate =>
          val failure = intercept[IllegalArgumentException] {
            sql(s"CREATE MATERIALIZED VIEW scalar_mv AS SELECT $aggregate FROM events")
          }
          assert(failure.getMessage.contains("A scalar materialized view supports"))
          assert(!spark.catalog.tableExists("scalar_mv"))
      }
    }
  }

  private def createEvents(valueType: String = "INT"): Unit =
    sql(s"""CREATE TABLE events (
           |  id INT, v $valueType, enabled BOOLEAN, marker INT, unrelated INT
           |) $dataEvolutionProperties""".stripMargin)

  private def createAndCheck(query: String): Snapshot = {
    sql(s"CREATE MATERIALIZED VIEW scalar_mv AS $query")
    checkResult(query)
    checkProgress()
  }

  private def refreshAndCheck(query: String, previous: Snapshot): Snapshot = {
    sql("REFRESH MATERIALIZED VIEW scalar_mv")
    checkResult(query)
    val snapshot = checkProgress()
    assert(snapshot.id() == previous.id() + 1L)
    snapshot
  }

  private def checkResult(query: String): Unit =
    checkAnswer(sql("SELECT * FROM scalar_mv"), sql(query).collect().toSeq)

  private def checkProgress(name: String = "scalar_mv"): Snapshot = {
    val source = table("events")
    val manager = source.snapshotManager()
    val latest = Option(manager.latestSnapshot())
    val identity = s"${source.uuid()}@${manager.branch()}"
    val snapshot = table(name).snapshotManager().latestSnapshot()
    val state = snapshot.refreshState()
    assert(
      state.sourceSnapshots().asScala.toMap == Map(identity -> latest.map(_.id()).getOrElse(0L)))
    snapshot
  }

  private def table(name: String): FileStoreTable =
    paimonCatalog.getTable(Identifier.create(dbName0, name)).asInstanceOf[FileStoreTable]

  private def fileAtRowId(input: FileStoreTable, id: Long): String =
    input
      .store()
      .newScan()
      .withRowRanges(Collections.singletonList(new Range(id, id)))
      .plan()
      .files()
      .get(0)
      .file()
      .fileName()

  private def withUnavailableFile[T](input: FileStoreTable, name: String)(read: => T): T = {
    val io = input.fileIO()
    val original = io.listFiles(input.location(), true).find(_.getPath.getName == name).get.getPath
    val saved = new Path(input.location(), "unavailable-data-backup")
    assert(io.rename(original, saved))
    try read
    finally assert(io.rename(saved, original))
  }
}
