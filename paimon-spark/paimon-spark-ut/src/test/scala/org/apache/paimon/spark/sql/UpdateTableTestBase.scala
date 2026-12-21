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
import org.apache.paimon.data.{BinaryString, GenericRow}
import org.apache.paimon.io.DataFilePathFactory
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.spark.catalyst.analysis.Update
import org.apache.paimon.spark.commands.UpdatePaimonTableCommand
import org.apache.paimon.spark.execution.PostponeMergeOnReadExec
import org.apache.paimon.table.source.DataSplit
import org.apache.paimon.utils.ExceptionUtils

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.PaimonUtils.createDataset
import org.apache.spark.sql.catalyst.expressions.Alias
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Project}
import org.assertj.core.api.Assertions.{assertThat, assertThatThrownBy}

import scala.collection.JavaConverters._
import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.DurationInt
import scala.util.Random

abstract class UpdateTableTestBase extends PaimonSparkTestBase {

  import testImplicits._

  test("Paimon Update: CHAR primary key self-assignment preserves the stored key") {
    assume(gteqSpark3_4)
    withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
      spark.sql(s"""
                   |CREATE TABLE T (k CHAR(3), v INT)
                   |TBLPROPERTIES ('primary-key'='k', 'bucket'='8', 'file.format'='parquet')
                   |""".stripMargin)
      writeWithJavaApi("T", GenericRow.of(BinaryString.fromString("a"), Int.box(10)))

      val bucket = spark.sql("SELECT __paimon_bucket FROM T").head().getInt(0)
      spark.sql("UPDATE T SET k = k, v = 20 WHERE v = 10")
      checkAnswer(spark.sql("SELECT k, v, __paimon_bucket FROM T"), Row("a  ", 20, bucket))
      spark.sql("UPDATE T SET v = 30 WHERE length(k) = 3")
      withSparkSQLConf("spark.sql.readSideCharPadding" -> "false") {
        checkAnswer(spark.sql("SELECT k, v, __paimon_bucket FROM T"), Row("a", 30, bucket))
      }
    }
  }

  for (width <- Seq(3, 128)) {
    test(s"Paimon Update: padded CHAR partition predicates still prune other partitions ($width)") {
      assume(gteqSpark3_4)
      withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
        spark.sql(s"""
                     |CREATE TABLE T (p CHAR($width), q INT, k INT, v INT)
                     |PARTITIONED BY (p, q)
                     |TBLPROPERTIES ('primary-key'='p,q,k', 'bucket'='8', 'file.format'='parquet')
                     |""".stripMargin)
        writeWithJavaApi(
          "T",
          GenericRow.of(BinaryString.fromString("a"), Int.box(0), Int.box(1), Int.box(10)),
          GenericRow.of(BinaryString.fromString("ab"), Int.box(2), Int.box(1), Int.box(11)),
          GenericRow.of(BinaryString.fromString("b"), Int.box(1), Int.box(1), Int.box(12))
        )

        withSparkSQLConf("spark.paimon.read.allow.fullScan" -> "false") {
          // Spark can coerce IN with NULL to STRING comparisons without padding the literals.
          val paddedA = "a" + " " * (width - 1)
          val paddedAa = "aa" + " " * (width - 2)
          Seq(
            "p = 'a'",
            "p <=> 'a'",
            s"p IN ('$paddedA', '$paddedAa', NULL)",
            "p = 'a' OR p = 'aa'",
            "p = 'a' OR q = 1").foreach {
            predicate => spark.sql(s"UPDATE T SET v = v + 1 WHERE $predicate")
          }
        }
        checkAnswer(
          spark.sql("SELECT rtrim(p), v FROM T"),
          Seq(Row("a", 15), Row("ab", 11), Row("b", 13)))
      }
    }
  }

  test("Paimon Update: ordered and negated predicates prune padded CHAR partitions") {
    assume(gteqSpark3_4)
    withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
      spark.sql("""
                  |CREATE TABLE T (p CHAR(3), k INT, v INT)
                  |PARTITIONED BY (p)
                  |TBLPROPERTIES ('primary-key'='p,k', 'bucket'='8', 'file.format'='parquet')
                  |""".stripMargin)
      spark.sql("INSERT INTO T VALUES ('b', 1, 10), ('c', 1, 10)")
      writeWithJavaApi("T", GenericRow.of(BinaryString.fromString("b"), Int.box(2), Int.box(10)))
      withSparkSQLConf("spark.paimon.read.allow.fullScan" -> "false") {
        Seq(
          "p > 'b'",
          "'b' < p",
          "p >= 'c'",
          "p <> 'b'",
          "p NOT IN ('b')",
          "NOT (p BETWEEN 'a  ' AND 'b  ')",
          "NOT (p = 'a' OR p = 'b')",
          "p IS DISTINCT FROM 'b'",
          "NOT (p <=> 'b')"
        ).foreach(predicate => spark.sql(s"UPDATE T SET v = v + 1 WHERE $predicate"))
        Seq("p < 'c'", "p <= 'b'", "p BETWEEN 'b  ' AND 'b  '", "NOT (p > 'b')").foreach {
          predicate => spark.sql(s"UPDATE T SET v = v + 10 WHERE $predicate")
        }
        withSparkSQLConf("spark.sql.alwaysInlineCommonExpr" -> "true") {
          spark.sql("UPDATE T SET v = v + 1 WHERE p BETWEEN 'b' AND 'b'")
        }
      }
      checkAnswer(
        spark.sql("SELECT rtrim(p), k, v FROM T"),
        Seq(Row("b", 1, 51), Row("b", 2, 51), Row("c", 1, 19)))
    }
  }

  test("Paimon Update: Parquet writes cannot reconstruct CHAR keys from an older ORC split") {
    assume(gteqSpark3_4)
    withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
      spark.sql("""
                  |CREATE TABLE T (k CHAR(3), v INT)
                  |TBLPROPERTIES ('primary-key'='k', 'bucket'='8', 'file.format'='orc')
                  |""".stripMargin)
      spark.sql("INSERT INTO T VALUES ('a', 10)")
      spark.sql("ALTER TABLE T SET TBLPROPERTIES ('file.format' = 'parquet')")
      val snapshot = loadTable("T").snapshotManager().latestSnapshotId()

      val session = spark.newSession()
      session.conf.set("spark.sql.readSideCharPadding", "true")
      session.conf.set("spark.sql.functionResolution.sessionOrder", "first")
      session.udf.register("raise_error", (_: String) => "z")
      checkAnswer(session.sql("SELECT raise_error('shadowed')"), Row("z"))
      assertThatThrownBy(() => session.sql(s"UPDATE paimon.$dbName0.T SET v = 20").collect())
        .hasStackTraceContaining("Cannot preserve the stored CHAR primary key")
      assertThat(loadTable("T").snapshotManager().latestSnapshotId()).isEqualTo(snapshot)
      checkAnswer(spark.sql("SELECT k, v FROM T"), Row("a  ", 10))
    }
  }

  test("Paimon Update: Parquet keys remain writable in a mixed-format merge split") {
    assume(gteqSpark3_4)
    withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
      spark.sql(
        """
          |CREATE TABLE T (BYTES_PRESERVED CHAR(3), v INT)
          |TBLPROPERTIES ('primary-key'='BYTES_PRESERVED', 'bucket'='1', 'file.format'='orc',
          |  'compaction.min.file-num'='100', 'sort-spill-threshold'='2')
          |""".stripMargin)
      spark.sql("INSERT INTO T VALUES ('a', 10), ('c', 10), ('e', 10)")
      spark.sql("ALTER TABLE T SET TBLPROPERTIES ('file.format' = 'parquet')")
      spark.sql("INSERT INTO T VALUES ('b', 10), ('d', 10)")
      // ORC decodes c as a short key. The matching Parquet record cannot prove that the older
      // version of this physical key was also stored without padding.
      writeWithJavaApi(
        "T",
        GenericRow.of(BinaryString.fromString("b  "), Int.box(11)),
        GenericRow.of(BinaryString.fromString("c"), Int.box(11)))

      val splits = loadTable("T").newReadBuilder().newScan().plan().splits().asScala
      assert(splits.size == 1)
      val files = splits.head.asInstanceOf[DataSplit].dataFiles().asScala
      assert(files.size == 3)
      assert(
        files.map(f => DataFilePathFactory.formatIdentifier(f.fileName())).toSet ==
          Set("orc", "parquet"))

      spark.sql("UPDATE T SET v = 20 WHERE substring(BYTES_PRESERVED, 1, 1) = 'b'")
      val snapshot = loadTable("T").snapshotManager().latestSnapshotId()
      for (key <- Seq("a", "c")) {
        assertThatThrownBy(
          () =>
            spark
              .sql(s"UPDATE T SET v = 30 WHERE substring(BYTES_PRESERVED, 1, 1) = '$key'")
              .collect())
          .hasStackTraceContaining("Cannot preserve the stored CHAR primary key")
      }
      assertThat(loadTable("T").snapshotManager().latestSnapshotId()).isEqualTo(snapshot)
      checkAnswer(
        spark.sql("SELECT rtrim(BYTES_PRESERVED), v FROM T"),
        Seq(Row("a", 10), Row("b", 20), Row("c", 11), Row("d", 10), Row("e", 10)))
    }
  }

  test("Paimon Update: mixed files cannot prove a compacted CHAR key's dynamic bucket") {
    assume(gteqSpark3_4)
    withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
      spark.sql("""
                  |CREATE TABLE T (k CHAR(3), v INT)
                  |TBLPROPERTIES ('primary-key'='k', 'bucket'='-1', 'file.format'='orc',
                  |  'dynamic-bucket.target-row-num'='3',
                  |  'dynamic-bucket.assigner-parallelism'='1', 'write-only'='true',
                  |  'num-levels'='2')
                  |""".stripMargin)
      spark.sql("INSERT INTO T VALUES ('a', 10), ('b', 10), ('c', 10)")
      spark.sql("INSERT INTO T VALUES ('a', 11), ('b', 11), ('c', 11)")
      spark.sql("ALTER TABLE T SET TBLPROPERTIES ('file.format' = 'parquet')")
      spark.sql(s"CALL paimon.sys.compact(table => '$dbName0.T')")
      spark.sql("ALTER TABLE T SET TBLPROPERTIES ('file.format' = 'orc')")
      spark.sql("INSERT INTO T VALUES ('b', 12)")
      spark.sql("ALTER TABLE T SET TBLPROPERTIES ('file.format' = 'parquet')")

      val splits = loadTable("T").newReadBuilder().newScan().plan().splits().asScala
      assert(splits.size == 1)
      val files = splits.head.asInstanceOf[DataSplit].dataFiles().asScala
      assert(files.exists(_.fileName().endsWith(".orc")))
      assert(
        files.exists(
          f => f.fileName().endsWith(".parquet") && f.minKey().getString(0).toString == "a"))

      val snapshot = loadTable("T").snapshotManager().latestSnapshotId()
      assertThatThrownBy(
        () => spark.sql("UPDATE T SET v = 20 WHERE substring(k, 1, 1) = 'a'").collect())
        .hasStackTraceContaining("Cannot preserve the stored CHAR primary key")
      assertThat(loadTable("T").snapshotManager().latestSnapshotId()).isEqualTo(snapshot)
      checkAnswer(
        spark.sql("SELECT v, __paimon_bucket FROM T WHERE substring(k, 1, 1) = 'a'"),
        Row(11, 0))
    }
  }

  test("Paimon Update: a CHAR key compacted from ORC must match its dynamic bucket index") {
    assume(gteqSpark3_4)
    withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
      spark.sql("""
                  |CREATE TABLE T (k CHAR(3), v INT)
                  |TBLPROPERTIES ('primary-key'='k', 'bucket'='-1', 'file.format'='orc',
                  |  'dynamic-bucket.target-row-num'='3',
                  |  'dynamic-bucket.assigner-parallelism'='1', 'write-only'='true',
                  |  'num-levels'='2')
                  |""".stripMargin)
      spark.sql("INSERT INTO T VALUES ('a', 10), ('b', 10), ('c', 10)")
      spark.sql("INSERT INTO T VALUES ('a', 11), ('b', 11), ('c', 11)")
      spark.sql("ALTER TABLE T SET TBLPROPERTIES ('file.format' = 'parquet')")
      spark.sql(s"CALL paimon.sys.compact(table => '$dbName0.T')")

      val splits = loadTable("T").newReadBuilder().newScan().plan().splits().asScala
      val files = splits.flatMap(_.asInstanceOf[DataSplit].dataFiles().asScala)
      assert(files.nonEmpty && files.forall(_.fileName().endsWith(".parquet")))

      val snapshot = loadTable("T").snapshotManager().latestSnapshotId()
      Seq(
        "UPDATE T SET v = 20 WHERE substring(k, 1, 1) = 'b'",
        """MERGE INTO T USING (SELECT 'b  ' AS k, 30 AS v) s ON T.k = s.k
          |WHEN MATCHED THEN UPDATE SET k = s.k, v = s.v""".stripMargin
      ).foreach {
        statement =>
          assertThatThrownBy(() => spark.sql(statement).collect())
            .hasStackTraceContaining("Cannot preserve the stored CHAR primary key")
      }
      assertThat(loadTable("T").snapshotManager().latestSnapshotId()).isEqualTo(snapshot)
      checkAnswer(
        spark.sql("SELECT rtrim(k), v, __paimon_bucket FROM T"),
        Seq(Row("a", 11, 0), Row("b", 11, 0), Row("c", 11, 0)))
    }
  }

  Seq(false, true).foreach {
    partitioned =>
      test(
        s"Paimon Update: Parquet CHAR keys keep their dynamic bucket (partitioned=$partitioned)") {
        assume(gteqSpark3_4)
        withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
          val (partitionColumn, partitionedBy, partitionKey, p) =
            if (partitioned) ("p INT, ", "PARTITIONED BY (p)", "p,", "1, ") else ("", "", "", "")
          spark.sql(s"""
                       |CREATE TABLE T (${partitionColumn}k CHAR(3), v INT) $partitionedBy
                       |TBLPROPERTIES ('primary-key'='${partitionKey}k', 'bucket'='-1',
                       |  'file.format'='parquet', 'dynamic-bucket.target-row-num'='3',
                       |  'dynamic-bucket.assigner-parallelism'='1', 'write-only'='true',
                       |  'num-levels'='2')
                       |""".stripMargin)
          spark.sql(s"INSERT INTO T VALUES ($p'a', 10), ($p'b', 10), ($p'c', 10)")
          spark.sql(s"INSERT INTO T VALUES ($p'a', 11), ($p'b', 11), ($p'c', 11)")
          spark.sql(s"CALL paimon.sys.compact(table => '$dbName0.T')")

          spark.sql("UPDATE T SET v = 20 WHERE substring(k, 1, 1) = 'b'")
          // A second UPDATE on the same row reads RowKind.UPDATE_AFTER through MergeFileSplitRead
          // and must still match the dynamic bucket hash index.
          spark.sql("UPDATE T SET v = 25 WHERE substring(k, 1, 1) = 'b'")
          val (source, on) = if (partitioned) ("1 AS p, ", "T.p = s.p AND ") else ("", "")
          spark.sql(s"""MERGE INTO T USING (SELECT $source'c  ' AS k, 30 AS v) s
                       |ON ${on}T.k = s.k
                       |WHEN MATCHED THEN UPDATE SET k = s.k, v = s.v""".stripMargin)
          checkAnswer(
            spark.sql("SELECT k, v, __paimon_bucket FROM T"),
            Seq(Row("a  ", 11, 0), Row("b  ", 25, 0), Row("c  ", 30, 0)))
        }
      }
  }

  test("Paimon Update: Parquet row updates in a mixed ORC and Parquet dynamic-bucket split") {
    assume(gteqSpark3_4)
    withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
      spark.sql("""
                  |CREATE TABLE T (k CHAR(3), v INT)
                  |TBLPROPERTIES ('primary-key'='k', 'bucket'='-1', 'file.format'='orc',
                  |  'dynamic-bucket.target-row-num'='100',
                  |  'dynamic-bucket.assigner-parallelism'='1', 'write-only'='true',
                  |  'num-levels'='2')
                  |""".stripMargin)
      spark.sql("INSERT INTO T VALUES ('a', 10), ('c', 10)")
      spark.sql("ALTER TABLE T SET TBLPROPERTIES ('file.format' = 'parquet')")
      spark.sql("INSERT INTO T VALUES ('b', 10)")

      val splits = loadTable("T").newReadBuilder().newScan().plan().splits().asScala
      assertThat(splits.size).isEqualTo(1)
      val files = splits.head.asInstanceOf[DataSplit].dataFiles().asScala
      assert(files.exists(_.fileName().endsWith(".orc")))
      assert(files.exists(_.fileName().endsWith(".parquet")))

      spark.sql("UPDATE T SET v = 20 WHERE substring(k, 1, 1) = 'b'")
      checkAnswer(
        spark.sql("SELECT k, v, __paimon_bucket FROM T ORDER BY k"),
        Seq(Row("a  ", 10, 0), Row("b  ", 20, 0), Row("c  ", 10, 0)))

      val snapshot = loadTable("T").snapshotManager().latestSnapshotId()
      assertThatThrownBy(
        () => spark.sql("UPDATE T SET v = 30 WHERE substring(k, 1, 1) = 'a'").collect())
        .hasStackTraceContaining("Cannot preserve the stored CHAR primary key")
      assertThat(loadTable("T").snapshotManager().latestSnapshotId()).isEqualTo(snapshot)
    }
  }

  test("Paimon Update: clustered mixed split preserves per-key provenance under value filter") {
    assume(gteqSpark3_4)
    withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
      spark.sql("""
                  |CREATE TABLE T (k CHAR(3), c INT, v INT)
                  |TBLPROPERTIES ('primary-key'='k', 'bucket'='1', 'file.format'='orc',
                  |  'pk-clustering-override'='true', 'clustering.columns'='c',
                  |  'deletion-vectors.enabled'='true', 'deletion-vectors.merge-on-read'='true')
                  |""".stripMargin)
      spark.sql("INSERT INTO T VALUES ('a', 1, 10), ('c', 3, 30)")
      spark.sql("ALTER TABLE T SET TBLPROPERTIES ('write-only'='true', 'file.format'='parquet')")
      spark.sql("INSERT INTO T VALUES ('b', 2, 20)")

      val splits = loadTable("T").newReadBuilder().newScan().plan().splits().asScala
      assertThat(splits.size).isEqualTo(1)
      val files = splits.head.asInstanceOf[DataSplit].dataFiles().asScala
      assert(files.exists(f => f.level() > 0 && f.fileName().endsWith(".orc")))
      assert(files.exists(f => f.level() == 0 && f.fileName().endsWith(".parquet")))

      spark.sql("UPDATE T SET v = 22 WHERE v = 20")
      checkAnswer(
        spark.sql("SELECT k, c, v, __paimon_bucket FROM T ORDER BY k"),
        Seq(Row("a  ", 1, 10, 0), Row("b  ", 2, 22, 0), Row("c  ", 3, 30, 0)))

      spark.sql("UPDATE T SET v = 23 WHERE substring(k, 1, 1) = 'b'")
      checkAnswer(
        spark.sql("SELECT k, c, v, __paimon_bucket FROM T ORDER BY k"),
        Seq(Row("a  ", 1, 10, 0), Row("b  ", 2, 23, 0), Row("c  ", 3, 30, 0)))

      // An L1 ORC row must still fail under a value filter.
      val snapshotBeforeOrcUpdate = loadTable("T").snapshotManager().latestSnapshotId()
      assertThatThrownBy(() => spark.sql("UPDATE T SET v = 99 WHERE v = 10").collect())
        .hasStackTraceContaining("Cannot preserve the stored CHAR primary key")
      assertThat(loadTable("T").snapshotManager().latestSnapshotId())
        .isEqualTo(snapshotBeforeOrcUpdate)

      // So must an L1 ORC row shadowed by a Parquet L0 row with the same decoded key.
      writeWithJavaApi("T", GenericRow.of(BinaryString.fromString("a"), Int.box(1), Int.box(15)))
      val snapshot = loadTable("T").snapshotManager().latestSnapshotId()
      assertThatThrownBy(() => spark.sql("UPDATE T SET v = 99 WHERE v = 15").collect())
        .hasStackTraceContaining("Cannot preserve the stored CHAR primary key")
      assertThat(loadTable("T").snapshotManager().latestSnapshotId()).isEqualTo(snapshot)
    }
  }

  test("Paimon Update: multi-bucket dynamic MERGE accepts Parquet CHAR keys in every bucket") {
    assume(gteqSpark3_4)
    withTable("S") {
      withSparkSQLConf(
        "spark.sql.readSideCharPadding" -> "true",
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.shuffle.partitions" -> "4") {
        spark.sql("""
                    |CREATE TABLE T (k CHAR(6), v INT)
                    |TBLPROPERTIES ('primary-key'='k', 'bucket'='-1', 'file.format'='parquet',
                    |  'dynamic-bucket.target-row-num'='32',
                    |  'dynamic-bucket.assigner-parallelism'='4',
                    |  'write-only'='true', 'num-levels'='2')
                    |""".stripMargin)
        spark.sql("INSERT INTO T SELECT CAST(id AS STRING), 10 FROM range(256)")
        spark.sql("CREATE TABLE S (k CHAR(6), v INT)")
        spark.sql("INSERT INTO S SELECT CAST(id AS STRING), 20 FROM range(256)")

        val bucketsBefore =
          spark.sql("SELECT count(DISTINCT __paimon_bucket) FROM T").collect().head.getLong(0)
        assert(bucketsBefore > 1)

        spark.sql("""
                    |MERGE INTO T t USING S s ON t.k = s.k
                    |WHEN MATCHED THEN UPDATE SET v = s.v
                    |""".stripMargin)
        checkAnswer(
          spark.sql("SELECT count(DISTINCT __paimon_bucket), count(*), sum(v) FROM T"),
          Row(bucketsBefore, 256L, 5120L))
      }
    }
  }

  test("Paimon Update: partial struct assignment preserves stored CHAR sibling bytes") {
    assume(gteqSpark3_4)
    withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
      spark.sql("""
                  |CREATE TABLE T (k CHAR(3), s STRUCT<c: CHAR(3), n: INT>, v INT)
                  |TBLPROPERTIES ('primary-key'='k', 'bucket'='8', 'file.format'='parquet')
                  |""".stripMargin)
      writeWithJavaApi(
        "T",
        GenericRow.of(
          BinaryString.fromString("a"),
          GenericRow.of(BinaryString.fromString("b"), Int.box(10)),
          Int.box(2)))
      spark.sql("UPDATE T SET s.n = 5 WHERE v = 2")
      withSparkSQLConf("spark.sql.readSideCharPadding" -> "false") {
        checkAnswer(spark.sql("SELECT k, s.c, s.n, v FROM T"), Row("a", "b", 5, 2))
      }
    }
  }

  test("Paimon Update: CHAR guard supports an existing bucket metadata projection") {
    assume(gteqSpark3_4)
    withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
      spark.sql("""
                  |CREATE TABLE T (k CHAR(3), v INT, __paimon_char_key_bucket INT)
                  |TBLPROPERTIES ('primary-key'='k', 'bucket'='8', 'file.format'='parquet')
                  |""".stripMargin)
      writeWithJavaApi("T", GenericRow.of(BinaryString.fromString("a"), Int.box(10), Int.box(42)))
      spark.sql("UPDATE T SET k = k, v = 20 WHERE __paimon_bucket >= 0")
      withSparkSQLConf("spark.sql.readSideCharPadding" -> "false") {
        checkAnswer(spark.sql("SELECT k, v, __paimon_char_key_bucket FROM T"), Row("a", 20, 42))
      }
    }
  }

  test("Paimon Update: a stored CHAR key from legacy Avro remains writable") {
    assume(gteqSpark3_4)
    withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
      spark.sql("""
                  |CREATE TABLE T (k CHAR(3), v INT)
                  |TBLPROPERTIES ('primary-key'='k', 'bucket'='8', 'file.format'='avro')
                  |""".stripMargin)
      spark.sql("INSERT INTO T VALUES ('a', 10)")
      val bucket = spark.sql("SELECT __paimon_bucket FROM T").head().getInt(0)
      spark.sql("ALTER TABLE T SET TBLPROPERTIES ('file.format' = 'parquet')")
      spark.sql("UPDATE T SET v = 20")
      withSparkSQLConf("spark.sql.readSideCharPadding" -> "false") {
        checkAnswer(spark.sql("SELECT k, v, __paimon_bucket FROM T"), Row("a  ", 20, bucket))
      }
    }
  }

  for (bucket <- Seq(8, -2)) {
    test(s"Paimon Update: a legacy key compacted to Parquet must match its bucket ($bucket)") {
      assume(gteqSpark3_4)
      withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
        spark.sql("""
                    |CREATE TABLE T (k CHAR(3), v INT)
                    |TBLPROPERTIES ('primary-key'='k', 'bucket'='8', 'file.format'='orc',
                    |               'write-only'='true', 'num-levels'='2')
                    |""".stripMargin)
        spark.sql("INSERT INTO T VALUES ('a', 10)")
        spark.sql("INSERT INTO T VALUES ('a', 11)")
        spark.sql("ALTER TABLE T SET TBLPROPERTIES ('file.format' = 'parquet')")
        spark.sql("CALL paimon.sys.compact(table => 'T')")
        if (bucket == -2) {
          spark.sql("ALTER TABLE T SET TBLPROPERTIES ('bucket' = '-2')")
        }
        val snapshot = loadTable("T").snapshotManager().latestSnapshotId()

        assertThatThrownBy(
          () => {
            val update = "UPDATE T SET v = 20"
            if (bucket == -2) {
              updateRows(update).collect()
            } else {
              spark.sql(update).collect()
            }
          })
          .hasStackTraceContaining("Cannot preserve the stored CHAR primary key")
        assertThat(loadTable("T").snapshotManager().latestSnapshotId()).isEqualTo(snapshot)
        checkAnswer(spark.sql("SELECT k, v FROM T"), Row("a  ", 11))
      }
    }
  }

  test("Paimon Update: CHAR keys use a bucket check unless postpone merge-on-read is enabled") {
    assume(gteqSpark3_4)
    withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
      spark.sql("""
                  |CREATE TABLE T (k CHAR(3), v INT)
                  |TBLPROPERTIES ('primary-key'='k', 'bucket'='-2', 'file.format'='parquet',
                  |               'postpone.batch-write-fixed-bucket'='true',
                  |               'postpone.default-bucket-num'='8')
                  |""".stripMargin)
      spark.sql("INSERT INTO T VALUES ('a', 10)")
      checkAnswer(spark.sql("SELECT __paimon_char_key_bucket = __paimon_bucket FROM T"), Row(true))
      val update = "UPDATE T SET v = 20"
      checkAnswer(updateRows(update), Row("a  ", 20))

      withSparkSQLConf("spark.paimon.postpone.merge-on-read" -> "true") {
        val updated = updateRows(update)
        assert(updated.queryExecution.sparkPlan.exists(_.isInstanceOf[PostponeMergeOnReadExec]))
        // PostponeMergeOnReadExec uses Spark 3.5 SQLMetrics APIs, so it can't execute on 3.3/3.4.
        if (gteqSpark3_5) {
          assertThatThrownBy(() => updated.collect())
            .hasStackTraceContaining("Cannot preserve the stored CHAR primary key")
        }
      }
    }
  }

  test("Paimon Update: rescaled fixed-bucket partition preserves stored CHAR primary keys") {
    assume(gteqSpark3_4)
    withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
      spark.sql("""
                  |CREATE TABLE T (p INT, k CHAR(3), v INT)
                  |PARTITIONED BY (p)
                  |TBLPROPERTIES ('primary-key'='p,k', 'bucket'='4', 'file.format'='parquet')
                  |""".stripMargin)
      spark.sql("""
                  |INSERT INTO T VALUES
                  |  (1, 'a', 10), (1, 'b', 20), (1, 'c', 30), (1, 'd', 40), (1, 'e', 50)
                  |""".stripMargin)
      spark.sql(s"CALL paimon.sys.create_branch('$dbName0.T', 'fb')")
      spark.sql("""
                  |INSERT INTO `T$branch_fb` VALUES
                  |  (2, 'a', 10), (2, 'b', 20), (2, 'c', 30), (2, 'd', 40), (2, 'e', 50)
                  |""".stripMargin)
      spark.sql("ALTER TABLE T SET TBLPROPERTIES ('bucket' = '8', 'scan.fallback-branch' = 'fb')")

      checkAnswer(
        updateRows("UPDATE T SET v = v + 1 WHERE p = 1"),
        Seq(
          Row(1, "a  ", 11),
          Row(1, "b  ", 21),
          Row(1, "c  ", 31),
          Row(1, "d  ", 41),
          Row(1, "e  ", 51))
      )

      spark.sql("UPDATE T SET v = v + 1 WHERE p = 2")
      checkAnswer(
        spark.sql("SELECT p, k, v FROM T WHERE p = 2 ORDER BY k"),
        Seq(
          Row(2, "a  ", 11),
          Row(2, "b  ", 21),
          Row(2, "c  ", 31),
          Row(2, "d  ", 41),
          Row(2, "e  ", 51))
      )
    }
  }

  test("Paimon Update: fallback branch with different bucket mode verifies CHAR keys per branch") {
    assume(gteqSpark3_4)
    withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
      spark.sql("""
                  |CREATE TABLE T (p INT, k CHAR(3), v INT)
                  |PARTITIONED BY (p)
                  |TBLPROPERTIES ('primary-key'='p,k', 'bucket'='-1', 'file.format'='parquet')
                  |""".stripMargin)
      spark.sql(s"CALL paimon.sys.create_branch('$dbName0.T', 'fb')")
      spark.sql("""
                  |ALTER TABLE `T$branch_fb` SET TBLPROPERTIES (
                  |  'bucket' = '8',
                  |  'file.format' = 'orc',
                  |  'write-only' = 'true',
                  |  'num-levels' = '2'
                  |)
                  |""".stripMargin)
      spark.sql("INSERT INTO `T$branch_fb` VALUES (1, 'a', 10)")
      spark.sql("INSERT INTO `T$branch_fb` VALUES (1, 'a', 11)")
      spark.sql("ALTER TABLE `T$branch_fb` SET TBLPROPERTIES ('file.format' = 'parquet')")
      spark.sql("CALL paimon.sys.compact(table => '`T$branch_fb`')")
      spark.sql("INSERT INTO `T$branch_fb` VALUES (2, 'b', 20)")
      spark.sql("ALTER TABLE T SET TBLPROPERTIES ('scan.fallback-branch' = 'fb')")

      val snapshot = loadTable("T").snapshotManager().latestSnapshotId()
      assertThatThrownBy(() => spark.sql("UPDATE T SET v = 12 WHERE p = 1").collect())
        .hasStackTraceContaining("Cannot preserve the stored CHAR primary key")
      assertThat(loadTable("T").snapshotManager().latestSnapshotId()).isEqualTo(snapshot)

      spark.sql("UPDATE T SET v = 21 WHERE p = 2")
      checkAnswer(spark.sql("SELECT p, k, v FROM T WHERE p = 2"), Row(2, "b  ", 21))
    }
  }

  private def updateRows(statement: String): DataFrame = {
    val sessionState = spark.sessionState
    val plan = sessionState.sqlParser.parsePlan(statement)
    val command = sessionState.executePlan(plan).analyzed.asInstanceOf[UpdatePaimonTableCommand]
    val output = command.alignedExpressions.map { case (value, attr) => Alias(value, attr.name)() }
    createDataset(spark, Project(output, Filter(command.condition, command.relation)))
  }

  test(s"Paimon Update: append-only table") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, dt STRING)
                 |""".stripMargin)

    spark.sql("""
                |INSERT INTO T
                |VALUES (1, 'a', '2024'), (2, 'b', '2024'), (3, 'c', '2025'), (4, 'd', '2025')
                |""".stripMargin)

    spark.sql("UPDATE T SET name = 'a_new' WHERE id = 1")
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((1, "a_new", "2024"), (2, "b", "2024"), (3, "c", "2025"), (4, "d", "2025")).toDF()
    )

    val snapshotManager = loadTable("T").snapshotManager()
    var lastSnapshotId = snapshotManager.latestSnapshotId()
    spark.sql("UPDATE T SET name = concat(name, '2') WHERE id % 2 == 0")
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((1, "a_new", "2024"), (2, "b2", "2024"), (3, "c", "2025"), (4, "d2", "2025")).toDF()
    )
    assertThat(lastSnapshotId + 1).isEqualTo(snapshotManager.latestSnapshotId())

    lastSnapshotId = snapshotManager.latestSnapshotId()
    spark.sql("UPDATE T SET name = 'empty_commit' WHERE id > 100")
    // no data need to be updated, it's an empty commit.
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((1, "a_new", "2024"), (2, "b2", "2024"), (3, "c", "2025"), (4, "d2", "2025")).toDF()
    )
    assertThat(lastSnapshotId).isEqualTo(snapshotManager.latestSnapshotId())
  }

  test(s"Paimon Update: append-only table with partition") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, dt STRING) PARTITIONED BY (dt)
                 |""".stripMargin)

    spark.sql("""
                |INSERT INTO T
                |VALUES (1, 'a', '2024'), (2, 'b', '2024'), (3, 'c', '2025'), (4, 'd', '2025')
                |""".stripMargin)

    spark.sql("UPDATE T SET name = concat(name, '2') WHERE dt <= '2024'")
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((1, "a2", "2024"), (2, "b2", "2024"), (3, "c", "2025"), (4, "d", "2025")).toDF()
    )

    spark.sql("UPDATE T SET name = concat(name, '3') WHERE dt = '2025' and id % 2 == 1")
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((1, "a2", "2024"), (2, "b2", "2024"), (3, "c3", "2025"), (4, "d", "2025")).toDF()
    )

    spark.sql("UPDATE T SET name = concat(name, '4') WHERE id % 2 == 0")
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((1, "a2", "2024"), (2, "b24", "2024"), (3, "c3", "2025"), (4, "d4", "2025")).toDF()
    )
  }

  test("Paimon Update: append-only table, condition contains subquery") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, dt STRING) PARTITIONED BY (dt)
                 |""".stripMargin)

    spark.sql("""
                |INSERT INTO T
                |VALUES (1, 'a', '2024'), (2, 'b', '2024'), (3, 'c', '2025'), (4, 'd', '2025')
                |""".stripMargin)

    Seq(2, 4, 6).toDF("key").createOrReplaceTempView("source")

    spark.sql("""
                |UPDATE T
                |SET name = concat(substring(name, 0, 1), '2')
                |WHERE id < (SELECT MIN(key) FROM source)""".stripMargin)
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((1, "a2", "2024"), (2, "b", "2024"), (3, "c", "2025"), (4, "d", "2025")).toDF()
    )

    // EXISTS
    spark.sql("""
                |UPDATE T
                |SET name = concat(substring(name, 0, 1), '3')
                |WHERE EXiSTS (SELECT * FROM source WHERE key > 5)""".stripMargin)
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((1, "a3", "2024"), (2, "b3", "2024"), (3, "c3", "2025"), (4, "d3", "2025")).toDF()
    )

    // NOT EXISTS
    spark.sql("""
                |UPDATE T
                |SET name = concat(substring(name, 0, 1), '4')
                |WHERE NOT EXiSTS (SELECT * FROM source WHERE key > 5)""".stripMargin)
    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY id"),
      Seq((1, "a3", "2024"), (2, "b3", "2024"), (3, "c3", "2025"), (4, "d3", "2025")).toDF()
    )

    // Spark support using Exists/In subqueries in Project node since Spark34 which is needed
    // in [[UpdatePaimonTableCommand#performUpdateForNonPkTable]].
    // So this case can only be passed since Spark34, todo: support it with Spark33-
    if (gteqSpark3_4) {
      // IN
      spark.sql("""
                  |UPDATE T
                  |SET name = concat(substring(name, 0, 1), '5')
                  |WHERE id IN (SELECT key FROM source)""".stripMargin)
      checkAnswer(
        spark.sql("SELECT * FROM T ORDER BY id"),
        Seq((1, "a3", "2024"), (2, "b5", "2024"), (3, "c3", "2025"), (4, "d5", "2025")).toDF()
      )

      // NOT IN
      spark.sql("""
                  |UPDATE T
                  |SET name = concat(substring(name, 0, 1), '6')
                  |WHERE id NOT IN (SELECT key FROM source)""".stripMargin)
      checkAnswer(
        spark.sql("SELECT * FROM T ORDER BY id"),
        Seq((1, "a6", "2024"), (2, "b5", "2024"), (3, "c6", "2025"), (4, "d5", "2025")).toDF()
      )
    }
  }

  CoreOptions.MergeEngine.values().foreach {
    mergeEngine =>
      {
        test(s"test update with merge engine $mergeEngine") {
          val options = if ("first-row".equals(mergeEngine.toString)) {
            s"'primary-key' = 'id', 'merge-engine' = '$mergeEngine', 'changelog-producer' = 'lookup'"
          } else {
            s"'primary-key' = 'id', 'merge-engine' = '$mergeEngine'"
          }
          spark.sql(s"""
                       |CREATE TABLE T (id INT, name STRING, dt STRING)
                       |TBLPROPERTIES ($options)
                       |""".stripMargin)

          spark.sql("INSERT INTO T VALUES (1, 'a', '11'), (2, 'b', '22')")

          if (Update.supportedMergeEngine.contains(mergeEngine)) {
            spark.sql("UPDATE T SET name = 'a_new' WHERE id = 1")
            val rows = spark.sql("SELECT * FROM T ORDER BY id").collectAsList()
            assertThat(rows.toString).isEqualTo("[[1,a_new,11], [2,b,22]]")
          } else
            assertThatThrownBy(() => spark.sql("UPDATE T SET name = 'a_new' WHERE id = 1"))
              .isInstanceOf(classOf[UnsupportedOperationException])
        }
      }
  }

  test(s"test update with primary key") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, dt STRING)
                 |TBLPROPERTIES ('primary-key' = 'id', 'merge-engine' = 'deduplicate')
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, 'a', '11'), (2, 'b', '22'), (3, 'c', '33')")

    assertThatThrownBy(() => spark.sql("UPDATE T SET id = 11 WHERE name = 'a'"))
      .hasMessageContaining("Can't update the primary key column.")
  }

  test(s"test update with no where") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, dt STRING)
                 |TBLPROPERTIES ('primary-key' = 'id, dt', 'merge-engine' = 'deduplicate')
                 |PARTITIONED BY (id)
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, 'a', '11'), (2, 'b', '22'), (3, 'c', '33')")

    spark.sql("UPDATE T SET name = 'a_new'")
    val rows = spark.sql("SELECT * FROM T ORDER BY id").collectAsList()
    assertThat(rows.toString).isEqualTo("[[1,a_new,11], [2,a_new,22], [3,a_new,33]]")
  }

  test(s"test update with alias") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, dt STRING)
                 |TBLPROPERTIES ('primary-key' = 'id, dt', 'merge-engine' = 'deduplicate')
                 |PARTITIONED BY (id)
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, 'a', '11'), (2, 'b', '22'), (3, 'c', '33')")

    spark.sql("UPDATE T AS t SET t.name = 'a_new' where id = 1")
    val rows = spark.sql("SELECT * FROM T ORDER BY id").collectAsList()
    assertThat(rows.toString).isEqualTo("[[1,a_new,11], [2,b,22], [3,c,33]]")
  }

  test(s"test update with alias assignment") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, c1 INT, c2 INT)
                 |TBLPROPERTIES ('primary-key' = 'id', 'merge-engine' = 'deduplicate')
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, 1, 11), (2, 2, 22), (3, 3, 33)")

    spark.sql("UPDATE T set c1 = c1 + 1, c2 = c2 + 1 where id = 1")
    val rows = spark.sql("SELECT * FROM T ORDER BY id").collectAsList()
    assertThat(rows.toString).isEqualTo("[[1,2,12], [2,2,22], [3,3,33]]")
  }

  test(s"test update with in condition and not in condition") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, dt STRING)
                 |TBLPROPERTIES ('primary-key' = 'id, dt', 'merge-engine' = 'deduplicate')
                 |PARTITIONED BY (dt)
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, 'a', '11'), (2, 'b', '22'), (3, 'c', '33')")

    spark.sql("UPDATE T set name = 'in_new' WHERE id IN (1)")
    val rows1 = spark.sql("SELECT * FROM T ORDER BY id").collectAsList()
    assertThat(rows1.toString).isEqualTo("[[1,in_new,11], [2,b,22], [3,c,33]]")

    spark.sql("UPDATE T set name = 'not_in_new' WHERE id NOT IN (2)")
    val rows2 = spark.sql("SELECT * FROM T ORDER BY id").collectAsList()
    assertThat(rows2.toString).isEqualTo("[[1,not_in_new,11], [2,b,22], [3,not_in_new,33]]")
  }

  test(s"test update with in subquery") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, dt STRING)
                 |TBLPROPERTIES ('primary-key' = 'id, dt', 'merge-engine' = 'deduplicate')
                 |PARTITIONED BY (dt)
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, 'a', '11'), (2, 'b', '22'), (3, 'c', '33')")

    import testImplicits._
    val df = Seq(1, 2).toDF("id")
    df.createOrReplaceTempView("updated_ids")
    spark.sql("UPDATE T set name = 'in_new' WHERE id IN (SELECT * FROM updated_ids)")
    val rows = spark.sql("SELECT * FROM T ORDER BY id").collectAsList()
    assertThat(rows.toString).isEqualTo("[[1,in_new,11], [2,in_new,22], [3,c,33]]")
  }

  test(s"test update with self subquery") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, dt STRING)
                 |TBLPROPERTIES ('primary-key' = 'id, dt', 'merge-engine' = 'deduplicate')
                 |PARTITIONED BY (dt)
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, 'a', '11'), (2, 'b', '22'), (3, 'c', '33')")

    spark.sql("UPDATE T set name = 'in_new' WHERE id IN (SELECT id + 1 FROM T)")
    val rows = spark.sql("SELECT * FROM T ORDER BY id").collectAsList()
    assertThat(rows.toString).isEqualTo("[[1,a,11], [2,in_new,22], [3,in_new,33]]")
  }

  test(s"test update with various column references") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, c1 INT, c2 INT, dt STRING)
                 |TBLPROPERTIES ('primary-key' = 'id, dt', 'merge-engine' = 'deduplicate')
                 |PARTITIONED BY (dt)
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, 1, 10, '11'), (2, 2, 20, '22'), (3, 3, 300, '33')")

    spark.sql("UPDATE T SET c1 = c2 + 1, c2 = 1000")
    val rows = spark.sql("SELECT * FROM T ORDER BY id").collectAsList()
    assertThat(rows.toString).isEqualTo("[[1,11,1000,11], [2,21,1000,22], [3,301,1000,33]]")
  }

  test(s"test update with struct column") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, s STRUCT<c1: INT, c2: STRING>, dt STRING)
                 |TBLPROPERTIES ('primary-key' = 'id, dt', 'merge-engine' = 'deduplicate')
                 |PARTITIONED BY (dt)
                 |""".stripMargin)

    spark.sql(
      "INSERT INTO T VALUES (1, struct(1, 'a'), '11'), (2, struct(2, 'b'), '22'), (3, struct(3, 'c'), '33')")

    spark.sql("UPDATE T SET s.c2 = 'a_new' WHERE s.c1 = 1")
    val rows = spark.sql("SELECT * FROM T ORDER BY id").collectAsList()
    assertThat(rows.toString).isEqualTo("[[1,[1,a_new],11], [2,[2,b],22], [3,[3,c],33]]")
  }

  test(s"test update with map column") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, m MAP<INT, STRING>, dt STRING)
                 |TBLPROPERTIES ('primary-key' = 'id, dt', 'merge-engine' = 'deduplicate')
                 |PARTITIONED BY (dt)
                 |""".stripMargin)

    spark.sql(
      "INSERT INTO T VALUES (1, map(1, 'a'), '11'), (2, map(2, 'b'), '22'), (3, map(3, 'c'), '33')")

    assertThatThrownBy(() => spark.sql("UPDATE T SET m.key = 11 WHERE id = 1"))

    spark.sql("UPDATE T SET m = map(11, 'a_new') WHERE id = 1")
    val rows = spark.sql("SELECT * FROM T ORDER BY id").collectAsList()
    assertThat(rows.toString).isEqualTo(
      "[[1,Map(11 -> a_new),11], [2,Map(2 -> b),22], [3,Map(3 -> c),33]]")
  }

  test(s"test update with conflicted column") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, s STRUCT<c1: INT, c2: STRING>, dt STRING)
                 |TBLPROPERTIES ('primary-key' = 'id, dt', 'merge-engine' = 'deduplicate')
                 |PARTITIONED BY (dt)
                 |""".stripMargin)

    spark.sql(
      "INSERT INTO T VALUES (1, struct(1, 'a'), '11'), (2, struct(2, 'b'), '22'), (3, struct(3, 'c'), '33')")

    assertThatThrownBy(
      () => spark.sql("UPDATE T SET s.c2 = 'a_new', s = struct(11, 'a_new') WHERE s.c1 = 1"))
      .hasMessageContaining("Conflicting assignments for 's'")
  }

  test("Paimon update: update table with char type") {
    sql("CREATE TABLE T (id INT, s STRING, c CHAR(1))")
    sql("INSERT INTO T VALUES (1, 's', 'a')")
    sql("UPDATE T SET c = 'b' WHERE id = 1")
    checkAnswer(sql("SELECT * FROM T"), Seq(Row(1, "s", "b")))
  }

  test("Paimon update: CHAR column stored without padding is read padded") {
    // The ORC reader drops the trailing spaces of a CHAR value; Spark pads it back on read since
    // 3.4, and the UPDATE must see the same value as a SELECT.
    assume(gteqSpark3_4)
    Seq(
      "'file.format' = 'orc'",
      "'file.format' = 'orc', 'deletion-vectors.enabled' = 'true'",
      "'file.format' = 'orc', 'primary-key' = 'id', 'bucket' = '1'"
    ).foreach {
      props =>
        withTable("t", "s") {
          sql(s"CREATE TABLE t (id INT, c CHAR(3), b INT) TBLPROPERTIES ($props)")
          sql("INSERT INTO t VALUES (1, 'a', 10), (2, 'b', 20)")
          checkAnswer(sql("SELECT id FROM t WHERE c = 'a'"), Seq(Row(1)))

          sql("UPDATE t SET b = length(c) WHERE c = 'a'")
          checkAnswer(
            sql("SELECT id, c, b FROM t ORDER BY id"),
            Seq(Row(1, "a  ", 3), Row(2, "b  ", 20)))

          // A correlated subquery reads it through an outer reference. Only on the primary-key
          // table, whose UPDATE keeps the condition in a Filter: the non-pk UPDATE moves it into a
          // Project.
          if (props.contains("primary-key")) {
            sql("CREATE TABLE s (k CHAR(3))")
            sql("INSERT INTO s VALUES ('b')")
            sql("UPDATE t SET b = 7 WHERE EXISTS (SELECT 1 FROM s WHERE s.k = t.c)")
            checkAnswer(
              sql("SELECT id, c, b FROM t ORDER BY id"),
              Seq(Row(1, "a  ", 3), Row(2, "b  ", 7)))
          }
        }
    }
  }

  test("Paimon update: CHAR partition value stored without padding is read padded") {
    // Paimon's Java API stores a CHAR value as given; Spark pads it on read since 3.4, and the
    // UPDATE must see the same value as a SELECT.
    assume(gteqSpark3_4)
    Seq(
      "'primary-key' = 'id,p', 'bucket' = '1'",
      "'bucket' = '-1'",
      "'bucket' = '-1', 'deletion-vectors.enabled' = 'true'",
      "'bucket' = '2', 'bucket-key' = 'id'"
    ).foreach {
      props =>
        withTable("t") {
          sql(
            s"CREATE TABLE t (id INT, p CHAR(3), v INT) PARTITIONED BY (p) TBLPROPERTIES ($props)")
          writeWithJavaApi("t", GenericRow.of(1, BinaryString.fromString("x"), 10))

          sql("UPDATE t SET v = 20 WHERE id = 1 AND length(p) = 1")
          checkAnswer(sql("SELECT id, p, v FROM t"), Seq(Row(1, "x  ", 10)))

          sql("UPDATE t SET v = length(p) WHERE p = 'x'")
          checkAnswer(sql("SELECT id, p, v FROM t"), Seq(Row(1, "x  ", 3)))
          // A row whose partition is not assigned stays in the partition as stored.
          withSparkSQLConf("spark.sql.readSideCharPadding" -> "false") {
            checkAnswer(sql("SELECT id, p, v FROM t"), Seq(Row(1, "x", 3)))
          }

          sql("UPDATE t SET P = P, v = 20 WHERE id = 1 AND length(p) = 3")
          checkAnswer(sql("SELECT id, p, v FROM t"), Seq(Row(1, "x  ", 20)))
        }
    }
  }

  test("Paimon update: CHAR column that is read or left untouched") {
    Seq(
      "",
      "TBLPROPERTIES ('deletion-vectors.enabled' = 'true')",
      "TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1')"
    ).foreach {
      props =>
        withTable("t", "s") {
          sql(s"CREATE TABLE t (id INT, c CHAR(3), b INT) $props")
          sql("INSERT INTO t VALUES (1, 'a', 10), (2, 'b', 20)")

          // The CHAR column is neither assigned nor read.
          sql("UPDATE t SET b = 0 WHERE id = 1")
          checkAnswer(
            sql("SELECT id, c, b FROM t ORDER BY id"),
            Seq(Row(1, "a  ", 0), Row(2, "b  ", 20)))

          // The condition reads it: the literal is padded the same way as the column.
          sql("UPDATE t SET b = 1 WHERE c = 'a'")
          checkAnswer(
            sql("SELECT id, c, b FROM t ORDER BY id"),
            Seq(Row(1, "a  ", 1), Row(2, "b  ", 20)))

          // An assignment value reads it and sees the padded value, like a SELECT does.
          sql("UPDATE t SET b = length(c) WHERE id = 2")
          checkAnswer(
            sql("SELECT id, c, b FROM t ORDER BY id"),
            Seq(Row(1, "a  ", 1), Row(2, "b  ", 3)))

          // A correlated subquery reads it through an outer reference. Only on the primary-key
          // table, whose UPDATE keeps the condition in a Filter: the non-pk UPDATE moves it into a
          // Project, and correlated subqueries there depend on the Spark version.
          if (props.contains("primary-key")) {
            sql("CREATE TABLE s (k CHAR(3))")
            sql("INSERT INTO s VALUES ('b')")
            sql("UPDATE t SET b = 7 WHERE EXISTS (SELECT 1 FROM s WHERE s.k = t.c)")
          } else {
            sql("UPDATE t SET b = 7 WHERE id = 2")
          }
          checkAnswer(
            sql("SELECT id, c, b FROM t ORDER BY id"),
            Seq(Row(1, "a  ", 1), Row(2, "b  ", 7)))

          // No condition at all.
          sql("UPDATE t SET b = 5")
          checkAnswer(
            sql("SELECT id, c, b FROM t ORDER BY id"),
            Seq(Row(1, "a  ", 5), Row(2, "b  ", 5)))
        }
    }
  }

  test("Paimon update: overlong CHAR value throws (same as INSERT)") {
    withTable("t_char") {
      sql("CREATE TABLE t_char (id INT, c CHAR(2))")
      sql("INSERT INTO t_char VALUES (1, 'aa')")
      assertThatThrownBy(() => sql("UPDATE t_char SET c = 'abc' WHERE id = 1"))
        .hasMessageContaining("char/varchar")
      checkAnswer(sql("SELECT * FROM t_char"), Seq(Row(1, "aa")))
    }
  }

  test("Paimon update: overlong VARCHAR value throws (same as INSERT)") {
    withTable("t_varchar") {
      sql("CREATE TABLE t_varchar (id INT, v VARCHAR(2))")
      sql("INSERT INTO t_varchar VALUES (1, 'bb')")
      assertThatThrownBy(() => sql("UPDATE t_varchar SET v = 'abc' WHERE id = 1"))
        .hasMessageContaining("char/varchar")
      checkAnswer(sql("SELECT * FROM t_varchar"), Seq(Row(1, "bb")))
    }
  }

  test("Paimon update: non pk table commit kind") {
    for (dvEnabled <- Seq(true, false)) {
      withTable("t") {
        sql(
          s"CREATE TABLE t (id INT, data INT) TBLPROPERTIES ('deletion-vectors.enabled' = '$dvEnabled')")
        sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS data FROM range(1, 4)")

        sql("UPDATE t SET data = 111 WHERE id = 1")
        checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(1, 111), Row(2, 2), Row(3, 3)))
        val table = loadTable("t")
        var latestSnapshot = table.latestSnapshot().get()
        assert(latestSnapshot.id == 2)
        assert(latestSnapshot.commitKind.equals(Snapshot.CommitKind.OVERWRITE))

        sql("UPDATE t SET data = 222 WHERE id = 2")
        checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(1, 111), Row(2, 222), Row(3, 3)))
        latestSnapshot = table.latestSnapshot().get()
        assert(latestSnapshot.id == 3)
        assert(latestSnapshot.commitKind.equals(Snapshot.CommitKind.OVERWRITE))
      }
    }
  }

  test("Paimon update: rewriting files of a fixed-bucket append table does not compact them") {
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

        sql("UPDATE t SET v = 'x' WHERE id = 1")
        checkAnswer(
          sql("SELECT * FROM t ORDER BY id"),
          Seq(Row(1, "x"), Row(2, "v2"), Row(3, "v3"), Row(4, "v4"), Row(5, "e")))
        val latestSnapshot = table.latestSnapshot().get()
        assert(latestSnapshot.id == before + 1)
        assert(latestSnapshot.commitKind.equals(Snapshot.CommitKind.OVERWRITE))
      }
    }
  }

  test("Paimon update: rewriting a fixed-bucket table after changing bucket number fails") {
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

        // The rewrite adds files with the new bucket number while the file of the other bucket
        // stays.
        val error = intercept[Exception](sql("UPDATE t SET v = 0 WHERE id = 1"))
        val trace = ExceptionUtils.stringifyException(error)
        assert(trace.contains("new bucket num 4, but the previous bucket num is 2"), trace)
        assert(table.latestSnapshot().get().id == before)
        checkAnswer(sql("SELECT count(*), sum(v) FROM t"), Row(6, 210))
      }
    }
  }

  test("Paimon update: pk dv table commit kind") {
    withTable("t") {
      sql(
        s"CREATE TABLE t (id INT, data INT) TBLPROPERTIES ('deletion-vectors.enabled' = 'true', 'primary-key' = 'id')")
      sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS data FROM range(1, 4)")
      sql("UPDATE t SET data = 111 WHERE id = 1")
      val table = loadTable("t")
      val latestSnapshot = table.latestSnapshot().get()
      assert(latestSnapshot.id == 4)
      assert(latestSnapshot.commitKind.equals(Snapshot.CommitKind.COMPACT))
    }
  }

  test("Paimon update: random concurrent update and dv table") {
    withTable("t") {
      val recordCount = 10000
      val maxCurrent = Random.nextInt(2) + 1

      sql(s"CREATE TABLE t (a INT, b INT) TBLPROPERTIES ('deletion-vectors.enabled' = 'true')")
      sql(s"INSERT INTO t SELECT id AS a, 0 AS b FROM range(0, $recordCount)")

      def run(): Future[Unit] = Future {
        for (_ <- 1 to 20) {
          try {
            val i = 20 + Random.nextInt(100)
            Random.nextInt(2) match {
              case 0 => sql(s"UPDATE t SET b = b + 1 WHERE (a % $i) = ${Random.nextInt(i)}")
              case 1 =>
                sql("CALL sys.compact(table => 't', options => 'compaction.min.file-num=1')")
              case 2 =>
                sql("CALL sys.compact(table => 't', order_strategy => 'order', order_by => 'a')")
            }
          } catch {
            case a: Throwable => assert(a.getMessage.contains("Conflicts during commits"))
          }
          checkAnswer(sql("SELECT count(*) FROM t"), Seq(Row(recordCount)))
        }
      }

      (1 to maxCurrent)
        .map(_ => run())
        .foreach(
          Await.result(_, 600.seconds)
        )
    }
  }
}
