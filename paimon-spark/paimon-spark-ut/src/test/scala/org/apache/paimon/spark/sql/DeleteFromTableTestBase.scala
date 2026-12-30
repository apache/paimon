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

import org.apache.paimon.{CoreOptions, Snapshot}
import org.apache.paimon.CoreOptions.MergeEngine
import org.apache.paimon.data.{BinaryString, GenericRow}
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.spark.catalyst.analysis.Delete
import org.apache.paimon.types.RowKind
import org.apache.paimon.utils.ExceptionUtils

import org.apache.spark.sql.Row
import org.assertj.core.api.Assertions.{assertThat, assertThatThrownBy}

abstract class DeleteFromTableTestBase extends PaimonSparkTestBase {

  import testImplicits._

  test(s"Paimon Delete: append-only table") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, dt STRING)
                 |""".stripMargin)

    spark.sql("""
                |INSERT INTO T
                |VALUES (1, 'a', '2024'), (2, 'b', '2024'), (3, 'c', '2025'), (4, 'd', '2025')
                |""".stripMargin)

    spark.sql("DELETE FROM T WHERE name = 'a'")
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((2, "b", "2024"), (3, "c", "2025"), (4, "d", "2025")).toDF()
    )

    spark.sql("DELETE FROM T WHERE dt = '2025'")
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((2, "b", "2024")).toDF()
    )
  }

  test("Paimon Delete: condition on a CHAR column") {
    Seq(
      "",
      "TBLPROPERTIES ('deletion-vectors.enabled' = 'true')",
      "TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1')"
    ).foreach {
      props =>
        withTable("t", "s") {
          sql(s"CREATE TABLE t (id INT, c CHAR(3), b INT) $props")
          sql("INSERT INTO t VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)")

          sql("DELETE FROM t WHERE c = 'a'")
          checkAnswer(
            sql("SELECT id, c, b FROM t ORDER BY id"),
            Seq(Row(2, "b  ", 20), Row(3, "c  ", 30)))

          // A correlated subquery reads it through an outer reference.
          sql("CREATE TABLE s (k CHAR(3))")
          sql("INSERT INTO s VALUES ('b')")
          sql("DELETE FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.k = t.c)")
          checkAnswer(sql("SELECT id, c, b FROM t ORDER BY id"), Seq(Row(3, "c  ", 30)))
        }
    }
  }

  test("Paimon Delete: CHAR column stored without padding is read padded") {
    // The ORC reader drops the trailing spaces of a CHAR value; Spark pads it back on read since
    // 3.4, and the DELETE must see the same value as a SELECT.
    assume(gteqSpark3_4)
    Seq(
      "'file.format' = 'orc'",
      "'file.format' = 'orc', 'deletion-vectors.enabled' = 'true'",
      "'file.format' = 'orc', 'primary-key' = 'id', 'bucket' = '1'"
    ).foreach {
      props =>
        withTable("t", "s") {
          sql(s"CREATE TABLE t (id INT, c CHAR(3), b INT) TBLPROPERTIES ($props)")
          sql("INSERT INTO t VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)")
          checkAnswer(sql("SELECT id FROM t WHERE c = 'a'"), Seq(Row(1)))

          sql("DELETE FROM t WHERE c = 'a'")
          checkAnswer(
            sql("SELECT id, c, b FROM t ORDER BY id"),
            Seq(Row(2, "b  ", 20), Row(3, "c  ", 30)))

          // A correlated subquery reads it through an outer reference.
          sql("CREATE TABLE s (k CHAR(3))")
          sql("INSERT INTO s VALUES ('b')")
          sql("DELETE FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.k = t.c)")
          checkAnswer(sql("SELECT id, c, b FROM t ORDER BY id"), Seq(Row(3, "c  ", 30)))
        }
    }
  }

  for (format <- Seq("orc", "parquet")) {
    test(s"Paimon Delete: file rewrite verifies the original CHAR key in $format") {
      assume(gteqSpark3_4)
      withTable("char_target") {
        withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
          sql(s"""
                 |CREATE TABLE char_target (k CHAR(3), p CHAR(3), v INT) PARTITIONED BY (p)
                 |TBLPROPERTIES ('primary-key' = 'p,k', 'bucket' = '1', 'file.format' = '$format',
                 |'merge-engine' = 'partial-update')
                 |""".stripMargin)
          writeWithJavaApi(
            "char_target",
            GenericRow.of(
              BinaryString.fromString("a  "),
              BinaryString.fromString("x"),
              Int.box(10)),
            GenericRow.of(BinaryString.fromString("b  "), BinaryString.fromString("x"), Int.box(20))
          )

          val delete = "DELETE FROM char_target WHERE p = 'x' AND v = 10"
          if (format == "orc") {
            val snapshotId = loadTable("char_target").snapshotManager().latestSnapshotId()
            assertThatThrownBy(() => sql(delete).collect())
              .hasStackTraceContaining("Cannot preserve the stored CHAR primary key")
            assertThat(loadTable("char_target").snapshotManager().latestSnapshotId())
              .isEqualTo(snapshotId)
            checkAnswer(
              sql("SELECT k, p, v FROM char_target"),
              Seq(Row("a  ", "x  ", 10), Row("b  ", "x  ", 20)))
          } else {
            sql(delete)
            withSparkSQLConf("spark.sql.readSideCharPadding" -> "false") {
              checkAnswer(sql("SELECT k, p, v FROM char_target"), Row("b  ", "x", 20))
            }
          }
        }
      }
    }
  }

  for (mergeEngine <- Seq("deduplicate", "partial-update")) {
    test(
      s"Paimon Delete: dynamic bucket rejects legacy ORC CHAR keys compacted to Parquet ($mergeEngine)") {
      assume(gteqSpark3_4)
      withTable("char_target") {
        withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
          sql(s"""
                 |CREATE TABLE char_target (k CHAR(3), v INT)
                 |TBLPROPERTIES (
                 |  'primary-key' = 'k',
                 |  'bucket' = '-1',
                 |  'file.format' = 'orc',
                 |  'merge-engine' = '$mergeEngine',
                 |  'dynamic-bucket.initial-buckets' = '1',
                 |  'dynamic-bucket.assigner-parallelism' = '1'
                 |)
                 |""".stripMargin)
          sql("INSERT INTO char_target VALUES ('a', 10), ('b', 10)")
          sql("INSERT INTO char_target VALUES ('a', 11)")
          sql("ALTER TABLE char_target SET TBLPROPERTIES ('file.format' = 'parquet')")
          sql("CALL paimon.sys.compact(table => 'char_target')")

          val snapshotId = loadTable("char_target").snapshotManager().latestSnapshotId()
          val buckets = sql("SELECT k, __paimon_bucket FROM char_target ORDER BY k").collect().toSeq

          assertThatThrownBy(() => sql("DELETE FROM char_target WHERE k = 'a'").collect())
            .hasStackTraceContaining("Cannot preserve the stored CHAR primary key")
          assertThat(loadTable("char_target").snapshotManager().latestSnapshotId())
            .isEqualTo(snapshotId)
          checkAnswer(
            sql("SELECT k, v FROM char_target ORDER BY k"),
            Seq(Row("a  ", 11), Row("b  ", 10)))
          checkAnswer(sql("SELECT k, __paimon_bucket FROM char_target ORDER BY k"), buckets)
        }
      }
    }
  }

  for (mergeEngine <- Seq("deduplicate", "partial-update")) {
    test(s"Paimon Delete: dynamic bucket accepts Parquet CHAR keys ($mergeEngine)") {
      assume(gteqSpark3_4)
      withTable("char_target") {
        withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
          sql(s"""
                 |CREATE TABLE char_target (k CHAR(3), v INT)
                 |TBLPROPERTIES (
                 |  'primary-key' = 'k',
                 |  'bucket' = '-1',
                 |  'file.format' = 'parquet',
                 |  'merge-engine' = '$mergeEngine',
                 |  'dynamic-bucket.initial-buckets' = '1',
                 |  'dynamic-bucket.assigner-parallelism' = '1'
                 |)
                 |""".stripMargin)
          sql("INSERT INTO char_target VALUES ('a', 10), ('b', 20)")
          if (mergeEngine == "partial-update") {
            sql("CALL paimon.sys.compact(table => 'char_target')")
          }
          sql("DELETE FROM char_target WHERE k = 'a'")
          withSparkSQLConf("spark.sql.readSideCharPadding" -> "false") {
            checkAnswer(sql("SELECT k, v FROM char_target"), Seq(Row("b  ", 20)))
          }
        }
      }
    }
  }

  test("Paimon Delete: file rewrite preserves Parquet CHAR keys in compacted postpone buckets") {
    assume(gteqSpark3_4)
    withTable("char_target") {
      withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
        sql("""
              |CREATE TABLE char_target (k CHAR(3), v INT)
              |TBLPROPERTIES (
              |  'primary-key' = 'k',
              |  'bucket' = '-2',
              |  'postpone.batch-write-fixed-bucket' = 'false',
              |  'postpone.default-bucket-num' = '1',
              |  'file.format' = 'parquet',
              |  'merge-engine' = 'partial-update'
              |)
              |""".stripMargin)
        withSparkSQLConf("spark.sql.legacy.charVarcharAsString" -> "true") {
          sql("INSERT INTO char_target VALUES ('a', 1), ('b', 2)")
        }
        // Compact without read-side padding so the stored keys stay unpadded.
        withSparkSQLConf("spark.sql.readSideCharPadding" -> "false") {
          sql("CALL sys.compact(table => 'char_target')")
        }
        sql("DELETE FROM char_target WHERE v = 1")
        withSparkSQLConf("spark.sql.readSideCharPadding" -> "false") {
          sql("CALL sys.compact(table => 'char_target')")
          checkAnswer(sql("SELECT k, v FROM char_target"), Seq(Row("b", 2)))
        }
      }
    }
  }

  test("Paimon Delete: row-level CHAR partition predicates match SELECT") {
    assume(gteqSpark3_4)
    withTable("t") {
      withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
        sql("""
              |CREATE TABLE t (id INT, p CHAR(3), v INT) PARTITIONED BY (p)
              |TBLPROPERTIES ('primary-key' = 'id,p', 'bucket' = '1', 'file.format' = 'parquet')
              |""".stripMargin)
        writeWithJavaApi(
          "t",
          GenericRow.of(1, BinaryString.fromString("x"), 10),
          GenericRow.of(2, BinaryString.fromString("y"), 20))

        val nonMatching = "id = 1 AND length(p) = 1"
        checkAnswer(sql(s"SELECT id FROM t WHERE $nonMatching"), Seq.empty)
        sql(s"DELETE FROM t WHERE $nonMatching")
        checkAnswer(sql("SELECT id FROM t"), Seq(Row(1), Row(2)))

        val matching = "id = 1 AND length(p) = 3"
        checkAnswer(sql(s"SELECT id FROM t WHERE $matching"), Row(1))
        sql(s"DELETE FROM t WHERE $matching")
        checkAnswer(sql("SELECT id FROM t"), Row(2))
      }
    }
  }

  test("Paimon Delete: CHAR partition value stored without padding is read padded") {
    // Paimon's Java API stores a CHAR value as given; Spark pads it on read since 3.4, and the
    // DELETE must see the same value as a SELECT.
    assume(gteqSpark3_4)
    Seq(
      "'primary-key' = 'id,p', 'bucket' = '1'",
      "'bucket' = '-1'",
      "'bucket' = '-1', 'deletion-vectors.enabled' = 'true'"
    ).foreach {
      props =>
        withTable("t") {
          sql(
            s"CREATE TABLE t (id INT, p CHAR(3), v INT) PARTITIONED BY (p) TBLPROPERTIES ($props)")
          writeWithJavaApi(
            "t",
            GenericRow.of(1, BinaryString.fromString("x"), 10),
            GenericRow.of(2, BinaryString.fromString("y"), 20))
          checkAnswer(sql("SELECT id FROM t WHERE length(p) = 3"), Seq(Row(1), Row(2)))

          // Only partition columns: truncates the partitions whose padded value matches.
          val delete = "DELETE FROM t WHERE length(p) = 1 OR p = 'x'"
          val plan = sql(s"EXPLAIN $delete").collect().map(_.getString(0)).mkString("\n")
          assert(plan.contains("TruncatePaimonTableWithFilter"), plan)
          sql(delete)
          checkAnswer(sql("SELECT id, p, v FROM t"), Seq(Row(2, "y  ", 20)))
        }
    }
  }

  test("Paimon Delete: ANSI partition conditions read only visible rows when conversion fails") {
    assume(gteqSpark3_4)
    withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
      withTable("t") {
        sql("""CREATE TABLE t (id INT, p CHAR(3), q STRING) PARTITIONED BY (p, q)
              |TBLPROPERTIES ('primary-key' = 'id,p,q', 'bucket' = '1',
              |'manifest.merge-min-count' = '1000')""".stripMargin)
        sql("INSERT INTO t VALUES (1, 'x', 'bad'), (2, 'x', '12')")
        sql("DELETE FROM t WHERE q = 'bad'")

        // A STRING partition condition has no CHAR padding to strip, so it never takes the CHAR
        // truncate path.
        val stringCondition = "CAST(regexp_extract(q, '(.*)', 1) AS INT) = 12"
        checkAnswer(sql(s"SELECT id FROM t WHERE $stringCondition"), Seq(Row(2)))
        sql(s"DELETE FROM t WHERE $stringCondition")
        checkAnswer(sql("SELECT id FROM t"), Seq.empty)

        // A row-level delete can leave files in a partition with no visible rows.
        sql("INSERT INTO t VALUES (3, 'bad', 'q'), (4, '12', 'q')")
        sql("DELETE FROM t WHERE id = 3")
        val charCondition = "CAST(p AS INT) = 12"
        checkAnswer(sql(s"SELECT id FROM t WHERE $charCondition"), Seq(Row(4)))
        sql(s"DELETE FROM t WHERE $charCondition")
        checkAnswer(sql("SELECT id FROM t"), Seq.empty)
      }
    }
  }

  test(s"Paimon Delete: append-only table, no match and full delete scenarios") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, dt STRING)
                 |""".stripMargin)

    spark.sql("""
                |INSERT INTO T
                |VALUES (1, 'a', '2024'), (2, 'b', '2024'), (3, 'c', '2025'), (4, 'd', '2025')
                |""".stripMargin)

    spark.sql("DELETE FROM T WHERE name = 'e'")
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((1, "a", "2024"), (2, "b", "2024"), (3, "c", "2025"), (4, "d", "2025")).toDF()
    )

    spark.sql("DELETE FROM T")
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      spark.emptyDataFrame
    )
  }

  test(
    s"Paimon Delete: append-only table, no match and full delete scenarios with partitioned table") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, dt STRING) PARTITIONED BY (dt)
                 |""".stripMargin)

    spark.sql("""
                |INSERT INTO T
                |VALUES (1, 'a', '2024'), (2, 'b', '2024'), (3, 'c', '2025'), (4, 'd', '2025')
                |""".stripMargin)

    spark.sql("DELETE FROM T WHERE name = 'e'")
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((1, "a", "2024"), (2, "b", "2024"), (3, "c", "2025"), (4, "d", "2025")).toDF()
    )

    spark.sql("DELETE FROM T")
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      spark.emptyDataFrame
    )
  }

  test(s"Paimon Delete: append-only table with partition") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, dt STRING) PARTITIONED BY (dt)
                 |""".stripMargin)

    spark.sql("""
                |INSERT INTO T
                |VALUES (1, 'a', '2024'), (2, 'b', '2024'), (3, 'c', '2025'), (4, 'd', '2025'),
                |(5, 'a', '2026'), (6, 'b', '2026'), (7, 'c', '2027'), (8, 'd', '2027')
                |""".stripMargin)

    spark.sql("DELETE FROM T WHERE name = 'a'")
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq(
        (2, "b", "2024"),
        (3, "c", "2025"),
        (4, "d", "2025"),
        (6, "b", "2026"),
        (7, "c", "2027"),
        (8, "d", "2027")).toDF()
    )

    spark.sql("DELETE FROM T WHERE dt = '2025'")
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((2, "b", "2024"), (6, "b", "2026"), (7, "c", "2027"), (8, "d", "2027")).toDF()
    )

    spark.sql("DELETE FROM T WHERE dt IN ('2026', '2027')")
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((2, "b", "2024")).toDF()
    )

    spark.sql("DELETE FROM T WHERE dt < '2023' OR  dt > '2025'")
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((2, "b", "2024")).toDF()
    )
  }

  test("Paimon Delete: append-only table, condition contains IN/NOT IN subquery") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, dt STRING) PARTITIONED BY (dt)
                 |""".stripMargin)

    spark.sql("""
                |INSERT INTO T
                |VALUES (1, 'a', '2024'), (2, 'b', '2024'),
                | (3, 'c', '2025'), (4, 'd', '2025'),
                | (5, 'e', '2026'), (6, 'f', '2026')
                |""".stripMargin)

    Seq(2, 4, 6).toDF("key").createOrReplaceTempView("source")

    spark.sql("""
                |DELETE FROM T
                |WHERE id >= (SELECT MAX(key) FROM source)""".stripMargin)
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((1, "a", "2024"), (2, "b", "2024"), (3, "c", "2025"), (4, "d", "2025"), (5, "e", "2026"))
        .toDF()
    )

    // IN
    spark.sql("""
                |DELETE FROM T
                |WHERE id IN (SELECT key FROM source)""".stripMargin)
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((1, "a", "2024"), (3, "c", "2025"), (5, "e", "2026")).toDF()
    )

    // NOT IN: (4, 5, 6)
    spark.sql("""
                |DELETE FROM T
                |WHERE id NOT IN (SELECT key + key % 3 FROM source)""".stripMargin)
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((5, "e", "2026")).toDF()
    )
  }

  test("Paimon Delete: append-only table, condition contains EXISTS/NOT EXISTS subquery") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, dt STRING) PARTITIONED BY (dt)
                 |""".stripMargin)

    spark.sql("""
                |INSERT INTO T
                |VALUES (1, 'a', '2024'), (2, 'b', '2024'), (3, 'c', '2025'), (4, 'd', '2025')
                |""".stripMargin)

    Seq(2, 4, 6).toDF("key").createOrReplaceTempView("source")

    // EXISTS
    spark.sql("""
                |DELETE FROM T
                |WHERE EXiSTS (SELECT * FROM source WHERE key > 7)""".stripMargin)
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((1, "a", "2024"), (2, "b", "2024"), (3, "c", "2025"), (4, "d", "2025")).toDF())

    // NOT EXISTS
    spark.sql("""
                |DELETE FROM T
                |WHERE NOT EXiSTS (SELECT * FROM source WHERE key > 5)""".stripMargin)
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((1, "a", "2024"), (2, "b", "2024"), (3, "c", "2025"), (4, "d", "2025")).toDF()
    )
    spark.sql("""
                |DELETE FROM T
                |WHERE NOT EXiSTS (SELECT * FROM source WHERE key > 7)""".stripMargin)
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      spark.emptyDataFrame
    )
  }

  CoreOptions.MergeEngine.values().foreach {
    mergeEngine =>
      {
        test(s"test delete with merge engine $mergeEngine") {
          val otherOptions =
            if ("first-row".equals(mergeEngine.toString)) "'changelog-producer' = 'lookup'," else ""
          spark.sql(s"""
                       |CREATE TABLE T (id INT, name STRING, age INT)
                       |TBLPROPERTIES (
                       |  $otherOptions
                       |  'primary-key' = 'id',
                       |  'merge-engine' = '$mergeEngine',
                       |  'write-only' = 'true')
                       |""".stripMargin)

          spark.sql("INSERT INTO T VALUES (1, 'a', NULL)")
          spark.sql("INSERT INTO T VALUES (2, 'b', NULL)")
          spark.sql("INSERT INTO T VALUES (1, NULL, 16)")

          if (Delete.supportedMergeEngine.contains(mergeEngine)) {
            if (mergeEngine != MergeEngine.DEDUPLICATE) {
              assertThatThrownBy(() => spark.sql("DELETE FROM T WHERE id = 1"))
                .hasMessageContaining("please use 'COMPACT' procedure first")
              spark.sql("CALL sys.compact(table => 'T')")
            }

            spark.sql("DELETE FROM T WHERE id = 1")
            assertThat(spark.sql("SELECT * FROM T").collectAsList().toString)
              .isEqualTo("[[2,b,null]]")
          } else {
            assertThatThrownBy(() => spark.sql("DELETE FROM T WHERE id = 1"))
              .isInstanceOf(classOf[UnsupportedOperationException])
              .hasMessageContaining(s"merge engine $mergeEngine can not support Delete")
          }
        }
      }
  }

  test("Paimon Delete: enable partial-update remove-record-on-delete on a table with data") {
    withTable("t") {
      sql("""CREATE TABLE t (id INT, name STRING, age INT)
            |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1', 'merge-engine' = 'partial-update')
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'a', NULL), (2, 'b', NULL)")
      sql("INSERT INTO t VALUES (1, NULL, 16)")

      // Without the option, deleting from uncompacted data is not possible.
      assertThatThrownBy(() => sql("DELETE FROM t WHERE id = 1"))
        .hasMessageContaining("please use 'COMPACT' procedure first")
      // The option has to be the same for all jobs, so a dynamic option cannot enable it.
      withSparkSQLConf("spark.paimon.partial-update.remove-record-on-delete" -> "true") {
        assertThatThrownBy(() => sql("DELETE FROM t WHERE id = 1"))
          .hasMessageContaining("cannot be changed by dynamic options")
      }
      // A dynamic option that keeps the value is fine.
      withSparkSQLConf("spark.paimon.partial-update.remove-record-on-delete" -> "false") {
        checkAnswer(sql("SELECT count(*) FROM t"), Seq(Row(2)))
      }

      sql("ALTER TABLE t SET TBLPROPERTIES ('partial-update.remove-record-on-delete' = 'true')")
      sql("DELETE FROM t WHERE age = 16")
      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(2, "b", null)))
      withSparkSQLConf("spark.paimon.partial-update.remove-record-on-delete" -> "TRUE") {
        checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(2, "b", null)))
      }

      // The table now holds -D records, which a disabled option would fail to merge.
      assertThatThrownBy(
        () =>
          sql(
            "ALTER TABLE t SET TBLPROPERTIES ('partial-update.remove-record-on-delete' = 'false')"))
        .hasMessageContaining("from true to false")
      assertThatThrownBy(
        () => sql("ALTER TABLE t UNSET TBLPROPERTIES ('partial-update.remove-record-on-delete')"))
        .hasMessageContaining("from true to false")
      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(2, "b", null)))
    }
  }

  test("Paimon Delete: cannot enable remove-record-on-delete with conflicting options") {
    Seq(
      "'ignore-delete' = 'true'",
      "'fields.g.sequence-group' = 'name,age'",
      "'fields.g.sequence-group' = 'name,age', 'partial-update.remove-record-on-sequence-group' = 'g'"
    ).foreach {
      options =>
        withTable("t") {
          sql(s"""CREATE TABLE t (id INT, name STRING, age INT, g INT)
                 |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1',
                 |'merge-engine' = 'partial-update', $options)
                 |""".stripMargin)
          sql("INSERT INTO t VALUES (1, 'a', 1, 1)")
          assertThatThrownBy(
            () =>
              sql(
                "ALTER TABLE t SET TBLPROPERTIES ('partial-update.remove-record-on-delete' = 'true')"))
            .hasMessageContaining("have conflicting behavior")
        }
    }
  }

  test("Paimon Delete: first-row table") {
    withTable("t") {
      sql("""CREATE TABLE t (id INT, name STRING)
            |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1', 'merge-engine' = 'first-row')
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')")

      assertThatThrownBy(() => sql("DELETE FROM t WHERE id = 3"))
        .isInstanceOf(classOf[UnsupportedOperationException])
        .hasMessageContaining("merge engine first-row can not support Delete")
    }
  }

  test(s"test delete with primary key") {
    spark.sql(
      s"""
         |CREATE TABLE T (id INT, name STRING, dt STRING)
         |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1', 'merge-engine' = 'deduplicate')
         |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, 'a', '11'), (2, 'b', '22'), (3, 'c', '33')")

    spark.sql("DELETE FROM T WHERE id = 1")

    val rows1 = spark.sql("SELECT * FROM T").collectAsList()
    assertThat(rows1.toString).isEqualTo("[[2,b,22], [3,c,33]]")

    spark.sql("DELETE FROM T WHERE id < 3")

    val rows2 = spark.sql("SELECT * FROM T").collectAsList()
    assertThat(rows2.toString).isEqualTo("[[3,c,33]]")
  }

  test(s"test delete with non-primary key") {
    spark.sql(
      s"""
         |CREATE TABLE T (id INT, name STRING, dt STRING)
         |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1', 'merge-engine' = 'deduplicate')
         |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, 'a', '11'), (2, 'b', '22'), (3, 'c', '33'), (4, 'a', '44')")

    spark.sql("DELETE FROM T WHERE name = 'a'")

    val rows1 = spark.sql("SELECT * FROM T").collectAsList()
    assertThat(rows1.toString).isEqualTo("[[2,b,22], [3,c,33]]")

    spark.sql("DELETE FROM T WHERE name < 'c'")

    val rows2 = spark.sql("SELECT * FROM T").collectAsList()
    assertThat(rows2.toString).isEqualTo("[[3,c,33]]")
  }

  test(s"test delete with no where") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, dt STRING)
                 |TBLPROPERTIES ('primary-key' = 'id', 'merge-engine' = 'deduplicate')
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, 'a', '11'), (2, 'b', '22'), (3, 'c', '33')")

    spark.sql("DELETE FROM T")

    val rows = spark.sql("SELECT * FROM T").collectAsList()
    assertThat(rows.toString).isEqualTo("[]")
  }

  test(s"test delete with in condition") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, dt STRING)
                 |TBLPROPERTIES ('primary-key' = 'id', 'merge-engine' = 'deduplicate')
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, 'a', '11'), (2, 'b', '22'), (3, 'c', '33')")

    spark.sql("DELETE FROM T WHERE id IN (1, 2)")

    val rows = spark.sql("SELECT * FROM T").collectAsList()
    assertThat(rows.toString).isEqualTo("[[3,c,33]]")
  }

  test(s"test delete with in subquery") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, dt STRING)
                 |TBLPROPERTIES ('primary-key' = 'id', 'merge-engine' = 'deduplicate')
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, 'a', '11'), (2, 'b', '22'), (3, 'c', '33')")

    import testImplicits._
    val df = Seq(1, 2).toDF("id")
    df.createOrReplaceTempView("deleted_ids")
    spark.sql("DELETE FROM T WHERE id IN (SELECT * FROM deleted_ids)")

    val rows = spark.sql("SELECT * FROM T").collectAsList()
    assertThat(rows.toString).isEqualTo("[[3,c,33]]")
  }

  test(s"test delete is drop partition") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, dt STRING, hh STRING)
                 |TBLPROPERTIES ('primary-key' = 'id, dt, hh', 'merge-engine' = 'deduplicate')
                 |PARTITIONED BY (dt, hh)
                 |""".stripMargin)

    spark.sql(
      "INSERT INTO T VALUES " +
        "(1, 'a', '2023-10-01', '12')," +
        "(2, 'b', '2023-10-01', '12')," +
        "(3, 'c', '2023-10-02', '12')," +
        "(4, 'd', '2023-10-02', '13')," +
        "(5, 'e', '2023-10-02', '14')," +
        "(6, 'f', '2023-10-02', '15')")

    // delete isn't drop partition
    spark.sql("DELETE FROM T WHERE name = 'a' and hh = '12'")
    val rows1 = spark.sql("SELECT * FROM T ORDER BY id").collectAsList()
    assertThat(rows1.toString).isEqualTo(
      "[[2,b,2023-10-01,12], [3,c,2023-10-02,12], [4,d,2023-10-02,13], [5,e,2023-10-02,14], [6,f,2023-10-02,15]]")

    // delete is drop partition
    spark.sql("DELETE FROM T WHERE hh = '12'")
    val rows2 = spark.sql("SELECT * FROM T ORDER BY id").collectAsList()
    assertThat(rows2.toString).isEqualTo(
      "[[4,d,2023-10-02,13], [5,e,2023-10-02,14], [6,f,2023-10-02,15]]")

    spark.sql("DELETE FROM T WHERE dt = '2023-10-02' and hh = '13'")
    val rows3 = spark.sql("SELECT * FROM T ORDER BY id").collectAsList()
    assertThat(rows3.toString).isEqualTo("[[5,e,2023-10-02,14], [6,f,2023-10-02,15]]")

    spark.sql("DELETE FROM T WHERE dt = '2023-10-02'")
    val rows4 = spark.sql("SELECT * FROM T ORDER BY id").collectAsList()
    assertThat(rows4.toString).isEqualTo("[]")
  }

  test(s"test delete producer changelog") {
    spark.sql(
      s"""
         |CREATE TABLE T (id INT, name STRING, dt STRING, hh STRING)
         |TBLPROPERTIES ('primary-key' = 'id, dt, hh', 'merge-engine' = 'deduplicate', 'changelog-producer'='input', 'delete.force-produce-changelog'='true')
         |PARTITIONED BY (dt, hh)
         |""".stripMargin)

    spark.sql(
      "INSERT INTO T VALUES " +
        "(1, 'a', '2023-10-01', '12')," +
        "(2, 'b', '2023-10-01', '12')," +
        "(3, 'c', '2023-10-02', '12')," +
        "(4, 'd', '2023-10-02', '13')," +
        "(5, 'e', '2023-10-02', '14')," +
        "(6, 'f', '2023-10-02', '15')")

    // delete isn't drop partition
    spark.sql("DELETE FROM T WHERE name = 'a' and hh = '12'")
    assertThat(spark.sql("SELECT * FROM `T$audit_log` WHERE rowkind='-D'").collectAsList().size())
      .isEqualTo(1)

    // delete is drop partition
    spark.sql("DELETE FROM T WHERE hh = '12'")
    assertThat(spark.sql("SELECT * FROM `T$audit_log` WHERE rowkind='-D'").collectAsList().size())
      .isEqualTo(3)
  }

  test("test delete producer changelog for full table delete") {
    // 'delete.force-produce-changelog' = 'true' must force a row-level delete and emit a '-D'
    // changelog row for every deleted row, even when the DELETE has no WHERE clause. A full-table
    // DELETE must not be rewritten to the metadata-only truncate fast path, which produces no
    // changelog and silently drops every delete from a downstream CDC consumer.
    spark.sql(
      s"""
         |CREATE TABLE T (id INT, name STRING, dt STRING, hh STRING)
         |TBLPROPERTIES ('primary-key' = 'id, dt, hh', 'merge-engine' = 'deduplicate', 'changelog-producer'='input', 'delete.force-produce-changelog'='true')
         |PARTITIONED BY (dt, hh)
         |""".stripMargin)

    spark.sql(
      "INSERT INTO T VALUES " +
        "(1, 'a', '2023-10-01', '12')," +
        "(2, 'b', '2023-10-01', '12')," +
        "(3, 'c', '2023-10-02', '12')," +
        "(4, 'd', '2023-10-02', '13')," +
        "(5, 'e', '2023-10-02', '14')," +
        "(6, 'f', '2023-10-02', '15')")

    // full-table delete: every row must show up as a '-D' changelog entry
    spark.sql("DELETE FROM T")
    assertThat(spark.sql("SELECT * FROM T").collectAsList().size()).isEqualTo(0)
    assertThat(spark.sql("SELECT * FROM `T$audit_log` WHERE rowkind='-D'").collectAsList().size())
      .isEqualTo(6)
  }

  test("Paimon Delete: delete null partition with specified default partition name") {
    spark.sql(s"""
                 |CREATE TABLE T (a INT, dt STRING)
                 |PARTITIONED BY (dt)
                 |TBLPROPERTIES ('partition.default-name'='__TEST_DEFAULT_PARTITION__')
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, '20240601'), (2, null)")
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY a"),
      Row(1, "20240601") :: Row(2, null) :: Nil
    )

    spark.sql("DELETE FROM T WHERE dt IS null")
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY a"),
      Row(1, "20240601") :: Nil
    )
  }

  test(s"Paimon Delete: delete with non-convertible partition filter") {
    sql("CREATE TABLE T (id INT, p STRING) PARTITIONED BY (p)")
    sql("INSERT INTO T VALUES (2, '2024-12-16'), (3, '2024-12-17'), (4, '2024-12-18')")
    sql("DELETE FROM T WHERE p >= date_sub('2024-12-17', 0) AND p < '2024-12-18'")
    checkAnswer(
      sql("SELECT * FROM T ORDER BY id"),
      Seq(Row(2, "2024-12-16"), Row(4, "2024-12-18"))
    )
  }

  test("Paimon delete: delete with metadata column") {
    spark.sql(s"""
                 |CREATE TABLE T (
                 |    id BIGINT,
                 |    c1 STRING)
                 |TBLPROPERTIES ('bucket' = '1', 'bucket-key' = 'id', 'file.format'='avro')
                 |""".stripMargin)
    spark.sql("insert into table T values(1, 'a')")

    val paths = spark.sql("SELECT __paimon_file_path FROM T").collect()
    assert(paths.length == 1)

    val path = paths(0).getString(0)
    spark.sql(s"delete from T where __paimon_file_path = '$path'")

    val paths2 = spark.sql("SELECT __paimon_file_path FROM T").collect()
    assert(paths2.length == 0)
  }

  CoreOptions.MergeEngine.values().foreach {
    mergeEngine =>
      {
        test(s"test delete with lookup, $mergeEngine") {

          val otherOptions = mergeEngine match {
            case MergeEngine.PARTIAL_UPDATE => "'partial-update.remove-record-on-delete' = 'true',"
            case MergeEngine.AGGREGATE => "'aggregation.remove-record-on-delete' = 'true',"
            case _ => ""
          }

          spark.sql(s"""
                       |CREATE TABLE T (id INT, name STRING, age INT)
                       |TBLPROPERTIES (
                       |  'changelog-producer' = 'lookup',
                       |  $otherOptions
                       |  'primary-key' = 'id',
                       |  'merge-engine' = '$mergeEngine')
                       |""".stripMargin)
          // insert
          spark.sql("INSERT INTO T VALUES (1, 'a', NULL)")
          spark.sql("INSERT INTO T VALUES (2, 'b', NULL)")
          // update
          spark.sql("INSERT INTO T VALUES (1, NULL, 16)")
          // delete
          if (Delete.supportedMergeEngine.contains(mergeEngine)) {
            spark.sql("DELETE FROM T WHERE id = 1")
            assertThat(spark.sql("SELECT * FROM T").collectAsList().toString)
              .isEqualTo("[[2,b,null]]")
          } else {
            assertThatThrownBy(() => spark.sql("DELETE FROM T WHERE id = 1"))
              .isInstanceOf(classOf[UnsupportedOperationException])
              .hasMessageContaining(s"merge engine $mergeEngine can not support Delete")
          }
        }
      }
  }

  test("Paimon Delete: partial update with remove record on sequence group") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, g INT, v BIGINT)
                 |TBLPROPERTIES (
                 |  'primary-key' = 'id',
                 |  'bucket' = '2',
                 |  'merge-engine' = 'partial-update',
                 |  'fields.g.sequence-group' = 'v',
                 |  'partial-update.remove-record-on-sequence-group' = 'g')
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, 1, 10), (2, 1, 20)")
    spark.sql("DELETE FROM T WHERE id = 1")

    checkAnswer(spark.sql("SELECT * FROM T"), Row(2, 1, 20L))
  }

  test("Paimon delete: non pk table commit kind") {
    for (dvEnabled <- Seq(true, false)) {
      withTable("t") {
        sql(
          s"CREATE TABLE t (id INT, data INT) TBLPROPERTIES ('deletion-vectors.enabled' = '$dvEnabled')")
        sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS data FROM range(1, 4)")

        sql("DELETE FROM t WHERE id = 1")
        checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(2, 2), Row(3, 3)))
        val table = loadTable("t")
        var latestSnapshot = table.latestSnapshot().get()
        assert(latestSnapshot.id == 2)
        assert(latestSnapshot.commitKind.equals(Snapshot.CommitKind.OVERWRITE))

        sql("DELETE FROM t WHERE id = 2")
        checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(3, 3)))
        latestSnapshot = table.latestSnapshot().get()
        assert(latestSnapshot.id == 3)
        assert(latestSnapshot.commitKind.equals(Snapshot.CommitKind.OVERWRITE))
      }
    }
  }

  test("Paimon delete: rewriting files of a fixed-bucket append table does not compact them") {
    for (fullCompaction <- Seq(false, true)) {
      withTable("t") {
        val props = if (fullCompaction) ", 'full-compaction.delta-commits' = '1'" else ""
        sql(
          s"CREATE TABLE t (id INT, v STRING) TBLPROPERTIES ('bucket' = '1', 'bucket-key' = 'id'$props)")
        sql("INSERT INTO t VALUES (1, 'a'), (5, 'e')")
        // With the rewritten file the bucket holds 5 files, the default compaction.min.file-num.
        Seq(2, 3, 4).foreach(i => sql(s"INSERT INTO t VALUES ($i, 'v$i')"))
        val table = loadTable("t")
        val before = table.latestSnapshot().get().id

        sql("DELETE FROM t WHERE id = 1")
        checkAnswer(sql("SELECT id FROM t ORDER BY id"), Seq(Row(2), Row(3), Row(4), Row(5)))
        val latestSnapshot = table.latestSnapshot().get()
        assert(latestSnapshot.id == before + 1)
        assert(latestSnapshot.commitKind.equals(Snapshot.CommitKind.OVERWRITE))
      }
    }
  }

  test("Paimon delete: rewriting a fixed-bucket table after changing bucket number fails") {
    for (ordered <- Seq(true, false)) {
      withTable("t") {
        sql(s"""
               |CREATE TABLE t (id INT, v INT) TBLPROPERTIES (
               |  'bucket' = '2',
               |  'bucket-key' = 'id',
               |  'bucket-append-ordered' = '$ordered')
               |""".stripMargin)
        sql("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50), (6, 60)")
        sql("ALTER TABLE t SET TBLPROPERTIES ('bucket' = '4')")
        val table = loadTable("t")
        assert(table.store().newScan().plan().files().size() == 2)
        val before = table.latestSnapshot().get().id

        // The file holding id 1 also holds other rows, so the rewrite adds files with the new
        // bucket number while the file of the other bucket stays.
        val error = intercept[Exception](sql("DELETE FROM t WHERE id = 1"))
        val trace = ExceptionUtils.stringifyException(error)
        assert(trace.contains("new bucket num 4, but the previous bucket num is 2"), trace)
        assert(table.latestSnapshot().get().id == before)
        checkAnswer(sql("SELECT count(*), sum(v) FROM t"), Row(6, 210))
      }
    }
  }

  test("Paimon delete: pk dv table commit kind") {
    withTable("t") {
      sql(
        s"CREATE TABLE t (id INT, data INT) TBLPROPERTIES ('deletion-vectors.enabled' = 'true', 'primary-key' = 'id')")
      sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS data FROM range(1, 4)")
      sql("DELETE FROM t WHERE id = 1")
      val table = loadTable("t")
      val latestSnapshot = table.latestSnapshot().get()
      assert(latestSnapshot.id == 4)
      assert(latestSnapshot.commitKind.equals(Snapshot.CommitKind.COMPACT))
    }
  }

  test("Paimon delete: delete with range condition") {
    withTable("t") {
      sql(s"CREATE TABLE t (id INT, v INT)")
      sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id FROM range (1, 50000)")
      sql("DELETE FROM t WHERE id >= 111 and id <= 444")

      checkAnswer(
        sql("SELECT count(*) FROM t"),
        Row(49665)
      )
    }
  }

  test("Paimon Delete: delete should not remove rows with NULL in condition column") {
    // Verifies that DELETE WHERE col = value does not incorrectly remove rows
    // where col IS NULL. This tests the fix for the NULL handling bug where
    // Not(condition) was used instead of Not(EqualNullSafe(condition, true)).
    for (dvEnabled <- Seq(true, false)) {
      withTable("t") {
        sql(
          s"CREATE TABLE t (id INT, name STRING) TBLPROPERTIES ('deletion-vectors.enabled' = '$dvEnabled')")
        sql("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, NULL), (4, 'a'), (5, NULL), (6, 'c')")

        sql("DELETE FROM t WHERE name = 'a'")

        checkAnswer(
          sql("SELECT * FROM t ORDER BY id"),
          Seq(Row(2, "b"), Row(3, null), Row(5, null), Row(6, "c"))
        )
      }
    }
  }

  test("Paimon Delete: delete with NULL in condition column for partitioned table") {
    for (dvEnabled <- Seq(true, false)) {
      withTable("t") {
        sql(s"""CREATE TABLE t (id INT, name STRING, pt STRING)
               |PARTITIONED BY (pt)
               |TBLPROPERTIES ('deletion-vectors.enabled' = '$dvEnabled')
               |""".stripMargin)
        sql(
          "INSERT INTO t VALUES (1, 'a', 'p1'), (2, NULL, 'p1'), (3, 'b', 'p1'), (4, NULL, 'p2'), (5, 'a', 'p2')")

        sql("DELETE FROM t WHERE name = 'a'")

        checkAnswer(
          sql("SELECT * FROM t ORDER BY id"),
          Seq(Row(2, null, "p1"), Row(3, "b", "p1"), Row(4, null, "p2"))
        )
      }
    }
  }

  test("Paimon Delete: sequence-group delete records with projected reads") {
    spark.sql("""
                |CREATE TABLE T (id INT, v1 INT, seq1 INT, v2 INT, seq2 INT)
                |TBLPROPERTIES (
                |  'primary-key' = 'id',
                |  'bucket' = '1',
                |  'merge-engine' = 'partial-update',
                |  'fields.seq1.sequence-group' = 'v1',
                |  'fields.seq2.sequence-group' = 'v2',
                |  'partial-update.remove-record-on-sequence-group' = 'seq2',
                |  'write-only' = 'true')
                |""".stripMargin)

    // mock two streams updating independent field groups for the same primary keys.
    spark.sql("INSERT INTO T VALUES (1, 10, 1, NULL, NULL), (2, 20, 1, NULL, NULL)")
    spark.sql("INSERT INTO T VALUES (1, NULL, NULL, 100, 1), (2, NULL, NULL, 200, 1)")
    checkAnswer(spark.sql("SELECT * FROM T"), Seq(Row(1, 10, 1, 100, 1), Row(2, 20, 1, 200, 1)))

    // A newer seq2 triggers whole-row deletion; seq1=NULL skips the first group.
    // Use the Paimon write API because SQL DELETE rewrites files for this configuration.
    val builder = loadTable("T").newBatchWriteBuilder()
    val write = builder.newWrite()
    val commit = builder.newCommit()
    try {
      val delete = GenericRow.of(1, null, null, null, 2)
      delete.setRowKind(RowKind.DELETE)
      write.write(delete)
      commit.commit(write.prepareCommit())
    } finally {
      write.close()
      commit.close()
    }

    // Keep both streams' insert files and the delete file separate for merging during reads.
    checkAnswer(spark.sql("SELECT COUNT(*) FROM `T$files`"), Row(3L))

    // Reading all columns retains seq2, so merging removes id=1 and combines both groups for id=2.
    checkAnswer(spark.sql("SELECT * FROM T"), Row(2, 20, 1, 200, 1))

    // seq2 controls row existence even when only the key, another group, or no columns are read.
    checkAnswer(spark.sql("SELECT COUNT(*) FROM T"), Row(1L))
    checkAnswer(spark.sql("SELECT id FROM T"), Row(2))
    checkAnswer(spark.sql("SELECT v1 FROM T"), Row(20))
  }
}
