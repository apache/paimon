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

import org.apache.paimon.catalog.Identifier
import org.apache.paimon.schema.SchemaChange
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.types.DataTypes

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.plans.logical.Aggregate
import org.apache.spark.sql.execution.LocalTableScanExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec

import java.sql.Date

class PushDownAggregatesTest extends PaimonSparkTestBase with AdaptiveSparkPlanHelper {

  private def runAndCheckAggregate(
      query: String,
      expectedRows: Seq[Row],
      expectedNumAggregates: Int): Unit = {
    val df = spark.sql(query)
    checkAnswer(df, expectedRows)
    assert(df.schema.names.toSeq == df.queryExecution.executedPlan.output.map(_.name))
    assert(df.queryExecution.analyzed.find(_.isInstanceOf[Aggregate]).isDefined)
    val numAggregates = collect(df.queryExecution.executedPlan) {
      case agg: BaseAggregateExec => agg
    }.size
    assert(numAggregates == expectedNumAggregates, query)
    if (numAggregates == 0) {
      assert(collect(df.queryExecution.executedPlan) {
        case scan: LocalTableScanExec => scan
        // For compatibility with Spark3.x
        case e if e.getClass.getName == "org.apache.spark.sql.execution.EmptyRelationExec" => e
      }.size == 1)
    }
  }

  /**
   * Checks COUNT(column) of table T against the rows a scan of the column returns, and whether it
   * was answered from the null counts of the data files.
   */
  private def checkCountColumn(column: String, pushedDown: Boolean): Unit = {
    val expected = spark.sql(s"SELECT $column FROM T").collect().count(!_.isNullAt(0)).toLong
    runAndCheckAggregate(
      s"SELECT COUNT($column) FROM T",
      Row(expected) :: Nil,
      if (pushedDown) 0 else 2)
  }

  test("Push down aggregate - metadata column") {
    withTable("T") {
      spark.sql(
        """
          |CREATE TABLE T (c1 INT, c2 STRING) TBLPROPERTIES ('bucket-key'='c1', 'bucket'='3')
          |""".stripMargin)
      spark.sql(
        "INSERT INTO T VALUES (1, 'x1'), (2, 'x2'), (3, 'x3'), (4, 'x4'), (5, 'x5'), (6, 'x6')")

      runAndCheckAggregate(
        "SELECT MIN(__paimon_bucket), MAX(__paimon_bucket) FROM T",
        Row(0, 2) :: Nil,
        2)
    }
  }

  test("Push down aggregate - append table without partitions") {
    withTable("T") {
      spark.sql("CREATE TABLE T (c1 INT, c2 STRING, c3 DOUBLE, c4 DATE)")

      runAndCheckAggregate("SELECT COUNT(*) FROM T", Row(0) :: Nil, 0)
      runAndCheckAggregate(
        "SELECT COUNT(*), MIN(c1), MIN(c3), MIN(c4) FROM T",
        Row(0, null, null, null) :: Nil,
        0)
      runAndCheckAggregate(
        "SELECT COUNT(*), MAX(c1), MAX(c3), MAX(c4) FROM T",
        Row(0, null, null, null) :: Nil,
        0)
      runAndCheckAggregate("SELECT COUNT(c1) FROM T", Row(0) :: Nil, 0)
      // min/max for string are not supported.
      runAndCheckAggregate("SELECT MIN(c2) FROM T", Row(null) :: Nil, 2)
      runAndCheckAggregate("SELECT MAX(c2) FROM T", Row(null) :: Nil, 2)

      // This query does not contain aggregate due to AQE optimize it to empty relation.
      runAndCheckAggregate("SELECT COUNT(*) FROM T GROUP BY c1", Nil, 0)
      runAndCheckAggregate("SELECT COUNT(*), COUNT(c1) FROM T", Row(0, 0) :: Nil, 0)
      runAndCheckAggregate(
        "SELECT COUNT(*) + 1, MIN(c1) * 10, MAX(c3) + 1.0 FROM T",
        Row(1, null, null) :: Nil,
        0)
      runAndCheckAggregate(
        "SELECT COUNT(*) as cnt, MIN(c4) as min_c4 FROM T",
        Row(0, null) :: Nil,
        0)
      // The cases with common data filters are not supported.
      runAndCheckAggregate("SELECT COUNT(*) FROM T WHERE c1 = 1", Row(0) :: Nil, 2)

      spark.sql(
        s"""
           |INSERT INTO T VALUES (1, 'xyz', 11.1, TO_DATE('2025-01-01', 'yyyy-MM-dd')),
           |(2, null, null, TO_DATE('2025-01-01', 'yyyy-MM-dd')), (3, 'abc', 33.3, null),
           |(3, 'abc', null, TO_DATE('2025-03-01', 'yyyy-MM-dd')), (null, 'abc', 44.4, TO_DATE('2025-03-01', 'yyyy-MM-dd'))
           |""".stripMargin)

      val date1 = Date.valueOf("2025-01-01")
      val date2 = Date.valueOf("2025-03-01")
      runAndCheckAggregate("SELECT COUNT(*) FROM T", Row(5) :: Nil, 0)
      runAndCheckAggregate(
        "SELECT COUNT(*) FROM T GROUP BY c1",
        Row(1) :: Row(1) :: Row(1) :: Row(2) :: Nil,
        2)
      runAndCheckAggregate("SELECT COUNT(c1) FROM T", Row(4) :: Nil, 0)

      runAndCheckAggregate("SELECT COUNT(*), MIN(c1), MAX(c1) FROM T", Row(5, 1, 3) :: Nil, 0)
      runAndCheckAggregate(
        "SELECT COUNT(*), MIN(c2), MAX(c2) FROM T",
        Row(5, "abc", "xyz") :: Nil,
        2)
      runAndCheckAggregate("SELECT COUNT(*), MIN(c3), MAX(c3) FROM T", Row(5, 11.1, 44.4) :: Nil, 0)
      runAndCheckAggregate(
        "SELECT COUNT(*), MIN(c4), MAX(c4) FROM T",
        Row(5, date1, date2) :: Nil,
        0)
      runAndCheckAggregate("SELECT COUNT(*), COUNT(c1) FROM T", Row(5, 4) :: Nil, 0)
      runAndCheckAggregate("SELECT COUNT(*), COUNT(*) + 1 FROM T", Row(5, 6) :: Nil, 0)
      runAndCheckAggregate(
        "SELECT COUNT(*) + 1, MIN(c1) * 10, MAX(c3) + 1.0 FROM T",
        Row(6, 10, 45.4) :: Nil,
        0)
      runAndCheckAggregate(
        "SELECT MIN(c3) as min, MAX(c4) as max FROM T",
        Row(11.1, date2) :: Nil,
        0)
      runAndCheckAggregate("SELECT COUNT(*), MIN(c3) FROM T WHERE c1 = 3", Row(2, 33.3) :: Nil, 2)
    }
  }

  test("Push down aggregate - append table with partitions") {
    withTable("T") {
      spark.sql("CREATE TABLE T (c1 INT, c2 LONG) PARTITIONED BY(day STRING, hour INT)")

      runAndCheckAggregate("SELECT COUNT(*) FROM T GROUP BY day", Nil, 0)
      runAndCheckAggregate(
        "SELECT day, hour, COUNT(*), MIN(c1), MIN(c1) FROM T GROUP BY day, hour",
        Nil,
        0)
      runAndCheckAggregate(
        "SELECT day, hour, COUNT(*), MIN(c2), MIN(c2) FROM T GROUP BY day, hour",
        Nil,
        0)
      runAndCheckAggregate(
        "SELECT day, COUNT(*), hour FROM T WHERE day= '2025-01-01' GROUP BY day, hour",
        Nil,
        0)
      // This query does not contain aggregate due to AQE optimize it to empty relation.
      runAndCheckAggregate("SELECT day, COUNT(*) FROM T GROUP BY c1, day", Nil, 0)

      spark.sql(
        """
          |INSERT INTO T VALUES(1, 100L, '2025-01-01', 1), (2, null, '2025-01-01', 1),
          |(3, 300L, '2025-03-01', 3), (3, 330L, '2025-03-01', 3), (null, 400L, '2025-03-01', null)
          |""".stripMargin)

      runAndCheckAggregate("SELECT COUNT(*) FROM T GROUP BY day", Row(2) :: Row(3) :: Nil, 0)
      runAndCheckAggregate(
        "SELECT day, hour, COUNT(*) as c FROM T GROUP BY day, hour",
        Row("2025-01-01", 1, 2) :: Row("2025-03-01", 3, 2) :: Row("2025-03-01", null, 1) :: Nil,
        0)
      runAndCheckAggregate(
        "SELECT day, COUNT(*), hour, MIN(c1), MAX(c1) FROM T GROUP BY day, hour",
        Row("2025-01-01", 2, 1, 1, 2) :: Row("2025-03-01", 2, 3, 3, 3) :: Row(
          "2025-03-01",
          1,
          null,
          null,
          null) :: Nil,
        0
      )
      runAndCheckAggregate(
        "SELECT hour, COUNT(*), MIN(c2) as min, MAX(c2) as max FROM T WHERE day='2025-03-01' GROUP BY day, hour",
        Row(3, 2, 300L, 330L) :: Row(null, 1, 400L, 400L) :: Nil,
        0
      )
      runAndCheckAggregate(
        "SELECT c1, day, COUNT(*) FROM T GROUP BY c1, day ORDER BY c1, day",
        Row(null, "2025-03-01", 1) :: Row(1, "2025-01-01", 1) :: Row(2, "2025-01-01", 1) :: Row(
          3,
          "2025-03-01",
          2) :: Nil,
        2
      )
    }
  }

  test("Push down aggregate - append table with dense statistics") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (c1 INT, c2 STRING, c3 DOUBLE, c4 DATE)
                  |TBLPROPERTIES('metadata.stats-mode' = 'none')
                  |""".stripMargin)
      spark.sql(
        s"""
           |INSERT INTO T VALUES (1, 'xyz', 11.1, TO_DATE('2025-01-01', 'yyyy-MM-dd')),
           |(2, null, null, TO_DATE('2025-01-01', 'yyyy-MM-dd')), (3, 'abc', 33.3, null),
           |(3, 'abc', null, TO_DATE('2025-03-01', 'yyyy-MM-dd')), (null, 'abc', 44.4, TO_DATE('2025-03-01', 'yyyy-MM-dd'))
           |""".stripMargin)

      val date1 = Date.valueOf("2025-01-01")
      val date2 = Date.valueOf("2025-03-01")
      runAndCheckAggregate("SELECT COUNT(*) FROM T", Row(5) :: Nil, 0)

      // for metadata.stats-mode = none, no available statistics.
      runAndCheckAggregate("SELECT COUNT(*), MIN(c1), MAX(c1) FROM T", Row(5, 1, 3) :: Nil, 2)
      runAndCheckAggregate(
        "SELECT COUNT(*), MIN(c2), MAX(c2) FROM T",
        Row(5, "abc", "xyz") :: Nil,
        2)
      runAndCheckAggregate("SELECT COUNT(*), MIN(c3), MAX(c3) FROM T", Row(5, 11.1, 44.4) :: Nil, 2)
      runAndCheckAggregate(
        "SELECT COUNT(*), MIN(c4), MAX(c4) FROM T",
        Row(5, date1, date2) :: Nil,
        2)
    }
  }

  test("Push down aggregate - column without min/max statistics") {
    // A column whose stats-mode is `counts` carries a null count but no min/max, which must not
    // be mistaken for a column that is all null.
    Seq("'fields.c1.stats-mode' = 'counts'", "'metadata.stats-mode' = 'counts'").foreach {
      statsMode =>
        withTable("T") {
          spark.sql(s"CREATE TABLE T (c1 INT, c2 INT) TBLPROPERTIES($statsMode)")
          spark.sql("INSERT INTO T VALUES (1, 10), (2, 20), (3, null)")
          runAndCheckAggregate("SELECT COUNT(*) FROM T", Row(3) :: Nil, 0)
          runAndCheckAggregate("SELECT MIN(c1), MAX(c1) FROM T", Row(1, 3) :: Nil, 2)
          runAndCheckAggregate("SELECT MIN(c1), MAX(c2) FROM T", Row(1, 20) :: Nil, 2)
        }
    }

    withTable("T") {
      spark.sql("CREATE TABLE T (c1 INT, c2 INT) TBLPROPERTIES('fields.c1.stats-mode' = 'counts')")
      spark.sql("INSERT INTO T VALUES (1, 10), (2, 20), (3, null)")
      // c2 still has full statistics
      runAndCheckAggregate("SELECT MIN(c2), MAX(c2) FROM T", Row(10, 20) :: Nil, 0)
      // A column added after the data was written is null in every existing file
      spark.sql("ALTER TABLE T ADD COLUMN c3 INT")
      spark.sql("INSERT INTO T VALUES (4, 40, 400)")
      runAndCheckAggregate("SELECT MIN(c3), MAX(c3) FROM T", Row(400, 400) :: Nil, 0)
    }
  }

  test("Push down aggregate - column type change that breaks ordering") {
    withTable("T") {
      spark.sql("CREATE TABLE T (c1 STRING, c2 INT)")
      // one file holds '100' and '2', so as strings its min is '100' and its max is '2'
      spark.sql("INSERT INTO T SELECT /*+ COALESCE(1) */ * FROM VALUES ('100', 1), ('2', 2)")
      // Spark only up-casts in ALTER TABLE, so change the type as Flink or the Java API would
      paimonCatalog.alterTable(
        Identifier.create(dbName0, "T"),
        SchemaChange.updateColumnType("c1", DataTypes.INT()),
        false)
      spark.sql("INSERT INTO T VALUES (50, 3)")
      runAndCheckAggregate("SELECT MIN(c1), MAX(c1) FROM T", Row(2, 100) :: Nil, 2)

      // a widening keeps the order of values, so the aggregate is still pushed down
      spark.sql("ALTER TABLE T ALTER COLUMN c2 TYPE BIGINT")
      runAndCheckAggregate("SELECT MIN(c2), MAX(c2) FROM T", Row(1L, 3L) :: Nil, 0)
    }
  }

  test("Push down aggregate - primary key table with deletion vector") {
    Seq(true, false).foreach(
      deletionVectorsEnabled => {
        withTable("T") {
          spark.sql(s"""
                       |CREATE TABLE T (c1 INT, c2 STRING)
                       |TBLPROPERTIES (
                       |'primary-key' = 'c1',
                       |'deletion-vectors.enabled' = $deletionVectorsEnabled
                       |)
                       |""".stripMargin)
          runAndCheckAggregate("SELECT COUNT(*) FROM T", Row(0) :: Nil, 0)

          spark.sql("INSERT INTO T VALUES(1, 'x'), (2, 'x'), (3, 'x'), (3, 'x')")
          runAndCheckAggregate("SELECT COUNT(*) FROM T", Row(3) :: Nil, 0)

          spark.sql("INSERT INTO T VALUES(1, 'x_1')")
          if (deletionVectorsEnabled) {
            runAndCheckAggregate("SELECT COUNT(*) FROM T", Row(3) :: Nil, 0)
            // should not push down min max for primary key table
            runAndCheckAggregate("SELECT MIN(c1) FROM T", Row(1) :: Nil, 2)
          } else {
            runAndCheckAggregate("SELECT COUNT(*) FROM T", Row(3) :: Nil, 2)
          }
        }
      })
  }

  test("Count with deletion-vector merge-on-read and level-0 files") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, value STRING)
            |TBLPROPERTIES (
            | 'primary-key' = 'id',
            | 'bucket' = '1',
            | 'deletion-vectors.enabled' = 'true',
            | 'deletion-vectors.merge-on-read' = 'true',
            | 'write-only' = 'true'
            |)
            |""".stripMargin)

      sql("INSERT INTO T VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      checkAnswer(sql("SELECT COUNT(*), MIN(level), MAX(level) FROM `T$files`"), Row(1, 0, 0))
      // A single non-overlapping L0 file has an exact row count.
      runAndCheckAggregate("SELECT COUNT(*) FROM T", Row(3) :: Nil, 0)

      sql("DELETE FROM T WHERE id = 2")
      checkAnswer(sql("SELECT COUNT(*), MIN(level), MAX(level) FROM `T$files`"), Row(2, 0, 0))
      // The L0 delete record overlaps with the original file and requires MOR.
      runAndCheckAggregate("SELECT COUNT(*) FROM T", Row(2) :: Nil, 2)

      sql("INSERT INTO T VALUES (1, 'updated'), (4, 'd')")
      checkAnswer(sql("SELECT COUNT(*), MIN(level), MAX(level) FROM `T$files`"), Row(3, 0, 0))
      checkAnswer(
        sql("SELECT * FROM T ORDER BY id"),
        Row(1, "updated") :: Row(3, "c") :: Row(4, "d") :: Nil)
      // Overlapping L0 files require MOR again, so Spark executes the aggregate.
      runAndCheckAggregate("SELECT COUNT(*) FROM T", Row(3) :: Nil, 2)
    }
  }

  test("Push down aggregate - table with deletion vector") {
    Seq(true, false).foreach(
      deletionVectorsEnabled => {
        Seq(true, false).foreach(
          primaryKeyTable => {
            withTable("T") {
              sql(s"""
                     |CREATE TABLE T (id INT)
                     |TBLPROPERTIES (
                     | 'deletion-vectors.enabled' = $deletionVectorsEnabled,
                     | '${if (primaryKeyTable) "primary-key" else "bucket-key"}' = 'id',
                     | 'bucket' = '1'
                     |)
                     |""".stripMargin)

              sql("INSERT INTO T SELECT id FROM range (0, 5000)")
              runAndCheckAggregate("SELECT COUNT(*) FROM T", Seq(Row(5000)), 0)

              sql("DELETE FROM T WHERE id > 100 and id <= 400")
              if (deletionVectorsEnabled || !primaryKeyTable) {
                runAndCheckAggregate("SELECT COUNT(*) FROM T", Seq(Row(4700)), 0)
              } else {
                runAndCheckAggregate("SELECT COUNT(*) FROM T", Seq(Row(4700)), 2)
              }
            }
          })
      })
  }

  test("Push down aggregate - non-primary-key DV table with tight bounds") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT)
            |TBLPROPERTIES (
            | 'deletion-vectors.enabled' = 'true',
            | 'bucket-key' = 'id',
            | 'bucket' = '1'
            |)
            |""".stripMargin)
      sql("INSERT INTO T SELECT id FROM range (0, 5000)")
      // No deleted rows, so split stats can answer MIN/MAX.
      runAndCheckAggregate("SELECT COUNT(*), MIN(id), MAX(id) FROM T", Row(5000, 0, 4999) :: Nil, 0)
      sql("DELETE FROM T WHERE id > 100 AND id <= 400")
      // Deleted rows make file stats wide, so Spark keeps MIN/MAX aggregation.
      runAndCheckAggregate("SELECT MIN(id), MAX(id) FROM T", Row(0, 4999) :: Nil, 2)
    }
  }

  test("Push down aggregate - count column") {
    withTable("T") {
      spark.sql("CREATE TABLE T (c1 INT, c2 STRING, c3 ARRAY<INT>, c4 INT NOT NULL)")
      runAndCheckAggregate("SELECT COUNT(c1), COUNT(c2) FROM T", Row(0, 0) :: Nil, 0)

      spark.sql(
        "INSERT INTO T VALUES (1, 'a', ARRAY(1), 1), (null, 'b', null, 2), (3, null, ARRAY(), 3)")
      // a file whose c1 is null in every row
      spark.sql(
        "INSERT INTO T VALUES (null, 'c', ARRAY(CAST(NULL AS INT)), 4), (null, '', null, 5)")
      spark.sql("INSERT INTO T VALUES (6, null, ARRAY(1, 2), 6)")

      checkCountColumn("c1", pushedDown = true)
      checkCountColumn("c2", pushedDown = true)
      checkCountColumn("c4", pushedDown = true)
      // the files keep no null count for a nested column
      checkCountColumn("c3", pushedDown = false)
      runAndCheckAggregate(
        "SELECT COUNT(*), COUNT(c1), MIN(c1), MAX(c1), COUNT(c2) FROM T",
        Row(6, 3, 1, 6, 4) :: Nil,
        0)
      runAndCheckAggregate("SELECT COUNT(c1), COUNT(c3) FROM T", Row(3, 4) :: Nil, 2)
      // only the plain count of a column is answered from null counts
      checkAnswer(spark.sql("SELECT COUNT(DISTINCT c4 % 2), COUNT(c1 + c4) FROM T"), Row(2, 3))
      spark.sql("INSERT INTO T VALUES (6, 'd', null, 7)")
      checkAnswer(spark.sql("SELECT COUNT(DISTINCT c1), COUNT(c1) FROM T"), Row(3, 4))
    }
  }

  test("Push down aggregate - count column of each file format and of sparse statistics") {
    Seq(
      "'file.format' = 'parquet'",
      "'file.format' = 'orc'",
      "'file.format' = 'avro'",
      "'metadata.stats-dense-store' = 'false'").foreach {
      property =>
        withTable("T") {
          spark.sql(s"CREATE TABLE T (c1 INT, c2 STRING) TBLPROPERTIES ($property)")
          spark.sql("INSERT INTO T VALUES (1, 'a'), (null, 'b'), (3, null)")
          spark.sql("INSERT INTO T VALUES (null, null)")
          checkCountColumn("c1", pushedDown = true)
          checkCountColumn("c2", pushedDown = true)
        }
    }
  }

  test("Push down aggregate - count column of a table with fallback branch") {
    withTable("T") {
      sql("CREATE TABLE T (id INT, dt STRING) PARTITIONED BY (dt)")
      sql("CALL sys.create_branch('test.T', 'b')")
      sql("ALTER TABLE T SET TBLPROPERTIES ('scan.fallback-branch' = 'b')")
      // from here the schema ids of the two branches name different schemas
      sql("ALTER TABLE T ADD COLUMN v INT")
      sql("ALTER TABLE `T$branch_b` ADD COLUMN v INT")
      sql("INSERT INTO `T$branch_b` (id, dt, v) VALUES (1, 'p', 10), (2, 'p', 20)")
      checkCountColumn("v", pushedDown = false)
      runAndCheckAggregate("SELECT COUNT(v), MIN(v), MAX(v) FROM T", Row(2, 10, 20) :: Nil, 2)
    }
  }

  test("Push down aggregate - count column grouped by partition") {
    withTable("T") {
      spark.sql("CREATE TABLE T (c1 INT, c2 STRING) PARTITIONED BY(day STRING)")
      spark.sql("INSERT INTO T VALUES (1, 'a', '2025-11-10'), (null, 'b', '2025-11-10')")
      spark.sql("INSERT INTO T VALUES (null, null, '2025-11-11')")
      spark.sql("INSERT INTO T VALUES (2, null, '2025-11-10'), (3, 'c', '2025-11-12')")

      runAndCheckAggregate(
        "SELECT day, COUNT(c1), COUNT(c2), COUNT(*) FROM T GROUP BY day",
        Row("2025-11-10", 2, 2, 3) :: Row("2025-11-11", 0, 0, 1) :: Row(
          "2025-11-12",
          1,
          1,
          1) :: Nil,
        0)
      runAndCheckAggregate("SELECT COUNT(c1) FROM T WHERE day = '2025-11-11'", Row(0) :: Nil, 0)
      // c2 is not a partition column, so the rows have to be read
      runAndCheckAggregate("SELECT COUNT(c1) FROM T WHERE c2 = 'a'", Row(1) :: Nil, 2)
    }
  }

  test("Push down aggregate - count column without null count statistics") {
    withTable("T") {
      spark.sql("CREATE TABLE T (c1 INT, c2 INT) TBLPROPERTIES('metadata.stats-mode' = 'none')")
      spark.sql("INSERT INTO T VALUES (1, 10), (null, 20), (3, null)")
      checkCountColumn("c1", pushedDown = false)
      checkCountColumn("c2", pushedDown = false)
    }

    withTable("T") {
      spark.sql("CREATE TABLE T (c1 INT, c2 INT) TBLPROPERTIES('fields.c1.stats-mode' = 'none')")
      spark.sql("INSERT INTO T VALUES (1, 10), (null, 20), (3, null)")
      checkCountColumn("c1", pushedDown = false)
      checkCountColumn("c2", pushedDown = true)
      // files written since have the null count, files written before still do not
      spark.sql("ALTER TABLE T SET TBLPROPERTIES('fields.c1.stats-mode' = 'counts')")
      spark.sql("INSERT INTO T VALUES (null, 40), (5, 50)")
      checkCountColumn("c1", pushedDown = false)
    }

    withTable("T") {
      spark.sql("CREATE TABLE T (c1 INT, c2 INT) TBLPROPERTIES('metadata.stats-mode' = 'counts')")
      spark.sql("INSERT INTO T VALUES (1, 10), (null, 20), (3, null)")
      checkCountColumn("c1", pushedDown = true)
      checkCountColumn("c2", pushedDown = true)
    }
  }

  test("Push down aggregate - count column with schema evolution") {
    withTable("T") {
      spark.sql("CREATE TABLE T (c1 INT, c2 INT, c3 INT)")
      spark.sql("INSERT INTO T VALUES (1, 10, 100), (2, null, 200), (3, 30, null)")

      // a column added after the data was written is null in every existing file
      spark.sql("ALTER TABLE T ADD COLUMN c4 INT")
      checkCountColumn("c4", pushedDown = true)
      spark.sql("INSERT INTO T VALUES (4, 40, 400, 4000), (5, 50, 500, null)")
      checkCountColumn("c4", pushedDown = true)

      // the files written before know the column by its old name
      spark.sql("ALTER TABLE T RENAME COLUMN c2 TO c2_renamed")
      checkCountColumn("c2_renamed", pushedDown = true)

      // a new column that takes the name of a dropped one has none of its values
      spark.sql("ALTER TABLE T DROP COLUMN c3")
      spark.sql("ALTER TABLE T ADD COLUMN c3 INT")
      checkCountColumn("c3", pushedDown = true)
      spark.sql("INSERT INTO T VALUES (6, 60, 6000, 600)")
      checkCountColumn("c3", pushedDown = true)

      // files written with another type of the column are read instead
      spark.sql("ALTER TABLE T ALTER COLUMN c1 TYPE BIGINT")
      checkCountColumn("c1", pushedDown = false)
      checkCountColumn("c4", pushedDown = true)
    }
  }

  test("Push down aggregate - count column with deleted rows") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, c1 INT)
            |TBLPROPERTIES (
            | 'deletion-vectors.enabled' = 'true',
            | 'bucket-key' = 'id',
            | 'bucket' = '1'
            |)
            |""".stripMargin)
      sql("INSERT INTO T SELECT id, IF(id % 3 = 0, NULL, id) FROM range (0, 5000)")
      checkCountColumn("c1", pushedDown = true)
      // whether a deleted row held a null is not recorded
      sql("DELETE FROM T WHERE id > 100 AND id <= 400")
      checkCountColumn("c1", pushedDown = false)
      runAndCheckAggregate("SELECT COUNT(*), COUNT(c1) FROM T", Row(4700, 3133) :: Nil, 2)
    }
  }

  test("Push down aggregate - count column of primary key table") {
    Seq(true, false).foreach {
      deletionVectorsEnabled =>
        withTable("T") {
          sql(s"""
                 |CREATE TABLE T (id INT, c1 INT)
                 |TBLPROPERTIES (
                 | 'deletion-vectors.enabled' = '$deletionVectorsEnabled',
                 | 'primary-key' = 'id',
                 | 'bucket' = '1'
                 |)
                 |""".stripMargin)
          sql("INSERT INTO T VALUES (1, 1), (2, null), (3, 3)")
          // the same keys again: a file of each write holds a version of them
          sql("INSERT INTO T VALUES (1, null), (2, 2), (4, 4)")
          checkCountColumn("c1", pushedDown = false)
          runAndCheckAggregate("SELECT COUNT(c1) FROM T", Row(3) :: Nil, 2)
        }
    }
  }

  test("Push down aggregate - count column of data evolution table") {
    withTable("T", "S") {
      sql("""
            |CREATE TABLE T (id INT, c1 INT, c2 INT)
            |TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')
            |""".stripMargin)
      sql("INSERT INTO T VALUES (1, 1, 1), (2, null, 2), (3, 3, null)")
      checkCountColumn("c1", pushedDown = true)

      // the rows get a second file that holds c1 only, their first file still counts its old nulls
      sql("CREATE TABLE S (id INT, c1 INT)")
      sql("INSERT INTO S VALUES (1, null), (2, 2), (3, null)")
      sql("MERGE INTO T USING S ON T.id = S.id WHEN MATCHED THEN UPDATE SET T.c1 = S.c1")
      checkCountColumn("c1", pushedDown = false)
      runAndCheckAggregate("SELECT COUNT(c1) FROM T", Row(1) :: Nil, 2)
    }
  }

  test("Push down aggregate: group by partial partition of a multi partition table") {
    sql(s"""
           |CREATE TABLE T (
           |c1 STRING,
           |c2 STRING,
           |c3 STRING,
           |c4 STRING,
           |c5 DATE)
           |PARTITIONED BY (c5, c1)
           |TBLPROPERTIES ('primary-key' = 'c5, c1, c3')
           |""".stripMargin)

    sql("INSERT INTO T VALUES ('t1', 'k1', 'v1', 'r1', '2025-01-01')")
    checkAnswer(
      sql("SELECT COUNT(*) FROM T GROUP BY c1"),
      Seq(Row(1))
    )
    checkAnswer(
      sql("SELECT c1, COUNT(*) FROM T GROUP BY c1"),
      Seq(Row("t1", 1))
    )
    checkAnswer(
      sql("SELECT COUNT(*), c1 FROM T GROUP BY c1"),
      Seq(Row(1, "t1"))
    )
  }

  // https://github.com/apache/paimon/issues/6610
  test("Push down aggregate: aggregate a column in one partition is all null and another is not") {
    withTable("T") {
      spark.sql("CREATE TABLE T (c1 INT, c2 LONG) PARTITIONED BY(day STRING)")

      spark.sql("INSERT INTO T VALUES (1, 2, '2025-11-10')")
      spark.sql("INSERT INTO T VALUES (null, 2, '2025-11-11')")

      runAndCheckAggregate("SELECT MIN(c1) FROM T", Row(1) :: Nil, 0)
      runAndCheckAggregate("SELECT MAX(c1) FROM T", Row(1) :: Nil, 0)
    }
  }
}
