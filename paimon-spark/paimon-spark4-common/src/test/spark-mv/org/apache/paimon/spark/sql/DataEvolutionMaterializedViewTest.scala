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

import org.apache.paimon.{CoreOptions, Snapshot, TableType}
import org.apache.paimon.append.dataevolution.{DataEvolutionCompactCoordinator, DataEvolutionCompactionCommitPreparation}
import org.apache.paimon.catalog.{DelegateCatalog, FileSystemCatalog, Identifier}
import org.apache.paimon.data.{BinaryString, GenericRow, InternalRow}
import org.apache.paimon.data.serializer.InternalRowSerializer
import org.apache.paimon.format.blob.BlobFileFormat.isBlobFile
import org.apache.paimon.fs.Path
import org.apache.paimon.io.{BundleRecords, DataFileMeta}
import org.apache.paimon.reader.RecordReaderIterator
import org.apache.paimon.spark.{PaimonSparkTestBase, SparkCatalog, SparkGenericCatalog, SparkMaterializedView}
import org.apache.paimon.spark.catalog.WithPaimonCatalog
import org.apache.paimon.spark.commands.CreatePaimonMaterializedViewCommand
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.SpecialFields.{rowTypeWithRowId, ROW_ID}
import org.apache.paimon.table.sink.CommitMessage
import org.apache.paimon.table.source.{DataSplit, EndOfScanException}
import org.apache.paimon.types.VectorType.isVectorStoreFile
import org.apache.paimon.utils.DataEvolutionUtils

import org.apache.spark.SparkException
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.parser.extensions.PaimonParseException
import org.apache.spark.sql.connector.catalog.{Identifier => SparkIdentifier, Table}

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

class DataEvolutionMaterializedViewTest extends PaimonSparkTestBase {

  test("create and refresh a Parquet materialized view after partial updates and a DV-only delete") {
    withTable("events", "pose_mv") {
      sql(s"""
             |CREATE TABLE events (id INT, payload VARIANT, enabled BOOLEAN)
             |TBLPROPERTIES ($dataEvolutionOptions)
             |""".stripMargin)
      sql("""INSERT INTO events VALUES (10, parse_json('{"pose":[10.5,null]}'), true)""")
      sql("""
            |INSERT INTO events SELECT /*+ COALESCE(1) */ * FROM VALUES
            |  (11, parse_json('{"pose":[20.5,null]}'), true),
            |  (12, parse_json('{"pose":[30.5,null]}'), true),
            |  (13, parse_json('{"pose":[40.5,null]}'), false)
            |""".stripMargin)
      sql("""INSERT INTO events VALUES (14, parse_json('{"pose":[50.5,null]}'), true)""")

      val source = table("events")
      val first = source.snapshotManager().latestSnapshot()
      val view = s"paimon.`$dbName0`.`pose_mv`"
      sql("USE paimon.default")
      try {
        sql(s"""
               |/* Initial population */
               |CREATE /* Parquet backing table */ MATERIALIZED VIEW $view AS
               |SELECT e.id, try_variant_get(e.payload, '$$.pose', 'array<float>') AS pose_200,
               |       ';' AS separator
               |FROM events AS e WHERE e.enabled;
               |""".stripMargin)
      } finally {
        sql(s"USE paimon.$dbName0")
      }
      val target = table("pose_mv")
      assert(!target.rowType().containsField("_paimon_mv_source_row_id"))
      assert(target.options().get(CoreOptions.TYPE.key()) == TableType.MATERIALIZED_TABLE.toString)
      assert(
        target.options().keySet().asScala.filter(_.startsWith("materialized-table.")).toSet ==
          Set(CoreOptions.MATERIALIZED_TABLE_DEFINITION_QUERY.key()))
      val bootstrap = target.snapshotManager().latestSnapshot()
      checkProgress(bootstrap, first)
      assert(bootstrap.nextRowId() == 4L)
      assert(
        sql("SELECT * FROM pose_mv").schema.fieldNames.toSeq ==
          Seq("id", "pose_200", "separator"))
      intercept[AnalysisException] {
        sql("SELECT _paimon_mv_source_row_id FROM pose_mv")
      }
      assert(
        target
          .newReadBuilder()
          .newScan()
          .plan()
          .splits()
          .asScala
          .flatMap(_.asInstanceOf[DataSplit].dataFiles().asScala)
          .forall(_.fileName().endsWith(".parquet")))
      val initialIds = rowIds("pose_mv")
      assert(initialIds(14) != rowIds("events")(14))
      sql("CACHE TABLE pose_mv")
      try {
        checkAnswer(
          sql("SELECT * FROM pose_mv"),
          Seq(
            Row(10, Seq(10.5f, null), ";"),
            Row(11, Seq(20.5f, null), ";"),
            Row(12, Seq(30.5f, null), ";"),
            Row(14, Seq(50.5f, null), ";")))

        sql("""UPDATE events SET payload = parse_json('{"pose":[11.5,null]}') WHERE id = 10""")
        val payloadUpdate = source.snapshotManager().latestSnapshot()
        assert(
          writtenColumns(source, payloadUpdate) == Set(source.rowType().getField("payload").id()))
        sql("UPDATE events SET enabled = true WHERE id = 13")
        val updated = source.snapshotManager().latestSnapshot()
        assert(writtenColumns(source, updated) == Set(source.rowType().getField("enabled").id()))
        assert(updated.nextRowId() == first.nextRowId())
        sql("DELETE FROM events WHERE id = 11")
        val deleted = source.snapshotManager().latestSnapshot()
        assert(source.store().manifestListFactory().create().readDeltaManifests(deleted).isEmpty)
        assert(deleted.indexManifest() != updated.indexManifest())

        val optionPrefix = s"spark.paimon.paimon.$dbName0.pose_mv"
        withSparkSQLConf(
          s"$optionPrefix.materialized-table.definition-query" -> "SELECT missing FROM events") {
          sql(s"REFRESH MATERIALIZED VIEW $view;")
        }
        checkAnswer(
          sql("SELECT * FROM pose_mv"),
          Seq(
            Row(10, Seq(11.5f, null), ";"),
            Row(12, Seq(30.5f, null), ";"),
            Row(13, Seq(40.5f, null), ";"),
            Row(14, Seq(50.5f, null), ";")))
        val refreshedIds = rowIds("pose_mv")
        Seq(12, 14).foreach(id => assert(refreshedIds(id) == initialIds(id)))
        val refreshed = target.snapshotManager().latestSnapshot()
        assert(refreshed.id() == bootstrap.id() + 1)
        assert(refreshed.nextRowId() == bootstrap.nextRowId().longValue() + 2L)

        checkProgress(refreshed, deleted)
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        assert(target.snapshotManager().latestSnapshot() == refreshed)
      } finally {
        sql("UNCACHE TABLE pose_mv")
      }
    }
  }

  test("maintain the hidden source row id in an explicit materialized backing table") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val sourceRowId = "_paimon_mv_source_row_id"
      sql(s"""CREATE TABLE pose_mv (id INT, $sourceRowId BIGINT NOT NULL)
             |TBLPROPERTIES ($dataEvolutionOptions,
             |'type' = 'materialized-table',
             |'materialized-table.definition-query' = 'SELECT id FROM events')""".stripMargin)
      insertEvents("(10), (20)")

      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(10), Row(20)))
      assert(rowIds("pose_mv", sourceRowId) == rowIds("events"))
      intercept[AnalysisException] {
        sql(s"SELECT $sourceRowId FROM pose_mv")
      }

      sql("DELETE FROM events WHERE id = 10")
      refreshAndCheck("id")
      assert(rowIds("pose_mv", sourceRowId) == rowIds("events"))
    }
  }

  test("reject global temp materialized view targets with a Paimon session catalog") {
    withDatabase("paimon.global_temp") {
      sql("CREATE DATABASE paimon.global_temp")
      withTable("events") {
        sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
        insertEvents("(1)")
        val definition = s"SELECT id FROM paimon.$dbName0.events"
        val target = "paimon.global_temp.pose_mv"
        val session = spark.newSession()
        session.conf.set("spark.sql.catalog.spark_catalog", classOf[SparkGenericCatalog].getName)
        session.conf.set("spark.sql.catalog.spark_catalog.warehouse", tempDBDir.getCanonicalPath)
        session.sql(s"USE paimon.$dbName0")
        val reservedNames = Seq("global_temp.pose_mv", "GLOBAL_TEMP.default.pose_mv")

        def assertRejected(command: String): Unit = {
          val error = intercept[IllegalArgumentException](session.sql(command))
          assert(error.getMessage.contains("global temporary namespace"))
        }

        reservedNames.foreach(
          name => assertRejected(s"CREATE MATERIALIZED VIEW $name AS $definition"))
        assert(!spark.catalog.tableExists(target))

        session.sql(s"CREATE MATERIALIZED VIEW $target AS $definition")
        insertEvents("(2)")
        reservedNames.foreach(name => assertRejected(s"REFRESH MATERIALIZED VIEW $name"))
        checkAnswer(session.sql(s"SELECT id FROM $target"), Row(1))
        session.sql(s"REFRESH MATERIALIZED VIEW $target")
        checkAnswer(session.sql(s"SELECT id FROM $target"), Seq(Row(1), Row(2)))
      }
    }
  }

  test("propagate catalog loading failures when resolving materialized view targets") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1)")
      val view = s"$dbName0.pose_mv"
      val target = s"paimon.$view"
      val definition = s"SELECT id FROM paimon.$dbName0.events"
      val plugin = "missing.catalog.Plugin"
      withSparkSQLConf(s"spark.sql.catalog.$dbName0" -> plugin) {
        val expected = intercept[SparkException](spark.sessionState.catalogManager.catalog(dbName0))
        val createError = intercept[SparkException] {
          sql(s"CREATE MATERIALIZED VIEW $view AS $definition")
        }
        assert(createError.getMessage == expected.getMessage)
        assert(!spark.catalog.tableExists(target))

        sql(s"CREATE MATERIALIZED VIEW $target AS $definition")
        insertEvents("(2)")
        val refreshError = intercept[SparkException](sql(s"REFRESH MATERIALIZED VIEW $view"))
        assert(refreshError.getMessage == expected.getMessage)
        checkAnswer(sql(s"SELECT id FROM $target"), Row(1))
      }
    }
  }

  test("resolve database-qualified materialized view targets in the current catalog") {
    val view = "default.pose_mv"
    withTable("events", s"paimon.$view") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1)")
      sql(s"CREATE MATERIALIZED VIEW $view AS SELECT id FROM paimon.$dbName0.events")
      checkAnswer(sql(s"SELECT id FROM paimon.$view"), Row(1))
      insertEvents("(2)")
      sql(s"REFRESH MATERIALIZED VIEW $view")
      checkAnswer(sql(s"SELECT id FROM paimon.$view"), Seq(Row(1), Row(2)))
    }
  }

  test("reject refresh after another catalog replaces a materialized view with an ordinary table") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1)")
      createMaterializedView("id")
      checkAnswer(sql("SELECT id FROM pose_mv"), Row(1))

      val peer = spark.newSession()
      val target = s"paimon.$dbName0.pose_mv"
      peer.sql(s"DROP TABLE $target")
      peer.sql(s"CREATE TABLE $target (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      peer.sql(s"INSERT INTO $target VALUES (42)")
      insertEvents("(2)")

      val error = intercept[IllegalArgumentException] {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
      }
      assert(error.getMessage.contains("is not a Paimon materialized view"))
      checkAnswer(sql("SELECT id FROM pose_mv"), Row(42))

      val reader = spark.newSession()
      reader.conf.set("spark.sql.catalog.paimon.cache-enabled", "false")
      checkAnswer(reader.sql(s"SELECT id FROM $target"), Row(42))
      checkAnswer(
        reader.sql(s"SELECT snapshot_id FROM paimon.$dbName0.`pose_mv$$snapshots`"),
        Row(1L))
    }
  }

  test("refresh a filtered projection with duplicate and null results") {
    withTable("events", "pose_mv") {
      sql(s"""
             |CREATE TABLE events (id INT, value INT, enabled BOOLEAN, ds STRING)
             |PARTITIONED BY (ds) TBLPROPERTIES ($dataEvolutionOptions)
             |""".stripMargin)
      insertEvents("(1, NULL, true, 'a'), (2, NULL, true, 'b'), (3, 30, false, 'a')")
      createMaterializedView("value", "enabled")
      val target = table("pose_mv")
      assert(target.rowType().getFieldNames.asScala.toSeq == Seq("value"))
      val initial = target.snapshotManager().latestSnapshot()
      assert(initial.nextRowId() == 2L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(null), Row(null)))

      sql("UPDATE events SET enabled = false WHERE id = 1")
      val removed = refreshAndCheck("value", "enabled")
      assert(removed.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(null))

      sql("DELETE FROM events WHERE id = 2")
      sql("UPDATE events SET enabled = true WHERE id = 3")
      val replaced = refreshAndCheck("value", "enabled")
      assert(replaced.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(30))
    }
  }

  test("prune excluded source files when appending rows or replaying filtered changes") {
    withTable("events", "pose_mv") {
      sql(s"""
             |CREATE TABLE events (id INT, value INT, ds STRING)
             |PARTITIONED BY (ds) TBLPROPERTIES ($dataEvolutionOptions)
             |""".stripMargin)
      insertEvents("(1, 10, 'kept'), (2, 20, 'ignored')")
      val predicate = "ds = 'kept' AND value > 0"
      createMaterializedView("id, value", predicate)
      val initialIds = rowIds("pose_mv")
      val source = table("events")

      def refreshWithoutLatestFile(): Unit = {
        val head = source.snapshotManager().latestSnapshot()
        val name = deltaFiles(source, head).head.fileName()
        val io = source.fileIO()
        val path = io.listFiles(source.location(), true).find(_.getPath.getName == name).get.getPath
        val backup = new Path(source.location(), "excluded-data-backup")
        assert(io.rename(path, backup))
        try {
          sql("REFRESH MATERIALIZED VIEW pose_mv")
          checkProgress(table("pose_mv").snapshotManager().latestSnapshot(), head)
          assert(rowIds("pose_mv") == initialIds)
        } finally {
          assert(io.rename(backup, path))
        }
      }

      insertEvents("(3, 30, 'ignored')")
      refreshWithoutLatestFile()
      sql("UPDATE events SET value = 40 WHERE id = 3")
      refreshWithoutLatestFile()

      sql("UPDATE events SET value = -1 WHERE id = 1")
      refreshAndCheck("id, value", predicate)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])

      sql("UPDATE events SET value = 7 WHERE id = 1")
      refreshAndCheck("id, value", predicate)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(1, 7))
    }
  }

  test("preserve ANSI filter errors when a partition predicate could prune the input") {
    withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
      withTable("events", "pose_mv") {
        sql(s"""
               |CREATE TABLE events (id INT, value STRING, ds STRING)
               |PARTITIONED BY (ds) TBLPROPERTIES ($dataEvolutionOptions)
               |""".stripMargin)
        insertEvents("(1, '10', 'kept')")
        createMaterializedView("id", "CAST(value AS INT) > 0 AND ds = 'kept'")
        val target = table("pose_mv")
        val initial = target.snapshotManager().latestSnapshot()
        insertEvents("(2, 'invalid', 'ignored')")

        val failure = intercept[Exception] {
          sql("REFRESH MATERIALIZED VIEW pose_mv")
        }
        assert(
          Iterator
            .iterate[Throwable](failure)(_.getCause)
            .takeWhile(_ != null)
            .exists(error => Option(error.getMessage).exists(_.contains("CAST_INVALID_INPUT"))))
        assert(target.snapshotManager().latestSnapshot() == initial)
        checkAnswer(sql("SELECT * FROM pose_mv"), Row(1))
      }
    }
  }

  test("evaluate a mixed OR when the partition column is absent from the data file") {
    withTable("events", "pose_mv", "group_mv") {
      sql(s"""
             |CREATE TABLE events (value INT, ds STRING)
             |PARTITIONED BY (ds)
             |TBLPROPERTIES ($dataEvolutionOptions, 'data-evolution.row-sidecar.enabled' = 'true')
             |""".stripMargin)
      val source = table("events")
      val partition = new InternalRowSerializer(source.schema().logicalPartitionType())
        .toBinaryRow(GenericRow.of(BinaryString.fromString("kept")))

      def appendWithoutPartitionColumn(value: Int): Unit = {
        val builder = source.newBatchWriteBuilder()
        val write = builder.newWrite().withWriteType(source.rowType().project("value"))
        val commit = builder.newCommit()
        try {
          write.writeBundle(
            partition,
            0,
            new BundleRecords {
              override def rowCount(): Long = 1L
              override def iterator(): java.util.Iterator[InternalRow] =
                Iterator.single[InternalRow](GenericRow.of(Int.box(value))).asJava
            }
          )
          commit.commit(write.prepareCommit())
        } finally {
          write.close()
          commit.close()
        }
      }

      appendWithoutPartitionColumn(-1)
      val predicate = "ds = 'kept' OR value > 0"
      createMaterializedView("value", predicate)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(-1))
      sql(
        "CREATE MATERIALIZED VIEW group_mv AS " +
          s"SELECT ds, MEDIAN(value) AS p50 FROM events WHERE $predicate GROUP BY ds")
      checkAnswer(sql("SELECT * FROM group_mv"), Row("kept", -1.0))

      appendWithoutPartitionColumn(-3)
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      sql("REFRESH MATERIALIZED VIEW group_mv")
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(-1), Row(-3)))
      checkAnswer(sql("SELECT * FROM group_mv"), Row("kept", -2.0))
    }
  }

  test("advance from an empty source to its first append") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      createMaterializedView("id", "true")

      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])
      val empty = table("pose_mv").snapshotManager().latestSnapshot()
      assert(empty.refreshState().sourceSnapshots().values().asScala.toSeq == Seq(0L))
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      assert(table("pose_mv").snapshotManager().latestSnapshot() == empty)

      sql("INSERT INTO events VALUES (1)")
      refreshAndCheck("id", "true")
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(1))
    }
  }

  test("reject a nondeterministic SELECT before publishing target data") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      assertCreateRejected(
        "SELECT rand() AS value FROM events",
        "requires deterministic built-in expressions")
    }
  }

  test("reject session variables and SQL substitution in a stored definition") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql("INSERT INTO events VALUES (1)")
      sql("DECLARE VARIABLE mv_bias INT DEFAULT 10")
      try {
        assertCreateRejected(
          "SELECT id + session.mv_bias AS value FROM events",
          "requires deterministic built-in expressions")
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS session.mv_bias")
      }

      withSparkSQLConf("spark.sql.variable.substitute" -> "true", "mv.bias" -> "10") {
        assertCreateRejected(
          "SELECT id + ${mv.bias} AS value FROM events",
          "cannot use SQL variable substitution")
      }
    }
  }

  test("refresh deterministic Spark runtime replacements") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, x INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val projection = "id, try_add(x, 5) AS value"
      val predicate = "nvl(try_add(x, 1), 0) >= 0"
      createMaterializedView(projection, predicate)
      insertEvents("(1, 1), (2, 2147483647), (3, NULL)")
      refreshAndCheck(projection, predicate)

      sql("UPDATE events SET x = -5 WHERE id = 1")
      sql("UPDATE events SET x = 4 WHERE id = 2")
      insertEvents("(4, 5)")
      refreshAndCheck(projection, predicate)
    }
  }

  test("refresh Spark read-side CHAR expressions") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, code CHAR(4)) TBLPROPERTIES ($dataEvolutionOptions)")
      val projection = "id, length(code) AS code_length"
      val predicate = "length(code) = 4"
      createMaterializedView(projection, predicate)
      sql("INSERT INTO events VALUES (1, 'a')")
      refreshAndCheck(projection, predicate)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(1, 4))

      sql("INSERT INTO events VALUES (2, 'ab')")
      refreshAndCheck(projection, predicate)
    }
  }

  test("reject catalog functions that are folded during analysis") {
    withTable("events", "pose_mv") {
      sql(s"""
             |CREATE TABLE events (id INT, ds STRING) PARTITIONED BY (ds)
             |TBLPROPERTIES ($dataEvolutionOptions)
             |""".stripMargin)
      sql("INSERT INTO events VALUES (1, 'a')")
      assertCreateRejected(
        s"SELECT id FROM events WHERE ds = sys.max_pt('$dbName0.events')",
        "requires Spark built-in functions")
    }
  }

  test("reject subqueries in a stored projection") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      assertCreateRejected(
        "SELECT (SELECT max(id) FROM events) AS id FROM events",
        "over one Paimon table")
    }
  }

  test("reject sources using an incremental batch scan mode") {
    withTable("events", "pose_mv") {
      sql(s"""
             |CREATE TABLE events (id INT)
             |TBLPROPERTIES ($dataEvolutionOptions, 'scan.mode' = 'latest-delta')
             |""".stripMargin)
      sql("INSERT INTO events VALUES (1)")
      sql("INSERT INTO events VALUES (2)")
      checkAnswer(sql("SELECT id FROM events"), Row(2))
      assertCreateRejected("SELECT id FROM events", "must read the current branch head")
    }
  }

  test("bootstrap with the latest source schema after DDL alone") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql("INSERT INTO events VALUES (1)")
      val head = table("events").snapshotManager().latestSnapshot()

      sql("ALTER TABLE events ALTER COLUMN id COMMENT 'event identifier'")
      sql("ALTER TABLE events ADD COLUMNS (extra INT)")
      createMaterializedView("id, extra", "true")
      assert(table("events").snapshotManager().latestSnapshot() == head)

      checkAnswer(sql("SELECT * FROM pose_mv"), sql("SELECT id, extra FROM events").collect().toSeq)
      val bootstrap = table("pose_mv").snapshotManager().latestSnapshot()
      checkProgress(bootstrap, head)
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(1, null))
      assert(table("pose_mv").snapshotManager().latestSnapshot() == bootstrap)
    }
  }

  test("skip projection refresh after a schema-only source change") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (a INT, b INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql("INSERT INTO events VALUES (10, 20)")
      val head = table("events").snapshotManager().latestSnapshot()
      createMaterializedView("a AS id", "true")
      val initial = table("pose_mv").snapshotManager().latestSnapshot()
      checkAnswer(sql("SELECT id FROM pose_mv"), Row(10))

      sql("ALTER TABLE events RENAME COLUMN a TO old_a")
      sql("ALTER TABLE events RENAME COLUMN b TO a")
      assert(table("events").snapshotManager().latestSnapshot() == head)

      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkAnswer(sql("SELECT id FROM pose_mv"), Row(10))
      assert(table("pose_mv").snapshotManager().latestSnapshot() == initial)
    }
  }

  test("clean up a failed initial refresh and keep a materialized view read-only in Spark") {
    withTable("events", "pose_mv", "copy_of_pose") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql("INSERT INTO events VALUES (1)")
      assertCreateRejected(
        "SELECT id AS _PAIMON_MV_SOURCE_ROW_ID FROM events",
        "Column names starting with _paimon_mv_ are reserved")
      withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
        assertCreateRejected("SELECT 10 DIV (id - 1) AS value FROM events", "DIVIDE_BY_ZERO")
      }

      createMaterializedView("id AS source_row_id", "id = 1")
      sql("CREATE MATERIALIZED VIEW IF NOT EXISTS pose_mv AS SELECT id FROM events WHERE id = 2")
      val target = table("pose_mv")
      val first = target.snapshotManager().latestSnapshot()
      intercept[AnalysisException] {
        sql("INSERT INTO pose_mv VALUES (2)")
      }
      intercept[AnalysisException] {
        sql("DELETE FROM pose_mv WHERE source_row_id = 1")
      }
      assert(target.snapshotManager().latestSnapshot() == first)
      checkAnswer(sql("SELECT source_row_id FROM pose_mv"), Row(1))

      sql("CREATE TABLE copy_of_pose LIKE pose_mv")
      sql("INSERT INTO copy_of_pose SELECT * FROM pose_mv")
      checkAnswer(sql("SELECT * FROM copy_of_pose"), Row(1))
      val copiedOptions = table("copy_of_pose").coreOptions().toConfiguration()
      assert(copiedOptions.get(CoreOptions.TYPE) == TableType.TABLE)
      assert(copiedOptions.get(CoreOptions.MATERIALIZED_TABLE_DEFINITION_QUERY) == null)
    }
  }

  test("reject projections over BLOB descriptors") {
    withTable("events", "pose_mv") {
      sql(s"""
             |CREATE TABLE events (id INT, picture BINARY)
             |TBLPROPERTIES ($dataEvolutionOptions, 'blob-field' = 'picture',
             |  'blob-as-descriptor' = 'true')
             |""".stripMargin)
      sql("INSERT INTO events VALUES (1, X'CAFE')")
      assertCreateRejected(
        "SELECT id, length(picture) AS value FROM events",
        "cannot read BLOB descriptors")
      createMaterializedView("id, id AS value", "true")
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(1, 1))
    }
  }

  test("reject definitions that read a BLOB view referencing a different table") {
    withTable("raw", "events", "pose_mv") {
      sql(s"""
             |CREATE TABLE raw (id INT, picture BINARY)
             |TBLPROPERTIES ($dataEvolutionOptions, 'blob-field' = 'picture')
             |""".stripMargin)
      sql("INSERT INTO raw VALUES (1, X'CAFE')")
      sql(s"""
             |CREATE TABLE events (id INT, picture BINARY)
             |TBLPROPERTIES ($dataEvolutionOptions, 'blob-field' = 'picture',
             |  'blob-view-field' = 'picture')
             |""".stripMargin)
      sql(s"""
             |INSERT INTO events
             |SELECT id, sys.blob_view('$dbName0.raw', 'picture', _ROW_ID) FROM raw
             |""".stripMargin)
      assertCreateRejected("SELECT length(picture) AS value FROM events", "BLOB views")
    }
  }

  test("retain Spark comparison semantics when filtering Parquet materialized view data") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, magnitude DOUBLE, raw BINARY) TBLPROPERTIES ($dataEvolutionOptions)")
      sql("INSERT INTO events VALUES (1, -0.0D, X'80')")
      sql("INSERT INTO events VALUES (2, 0.0D, X'81')")
      sql(
        "INSERT INTO events SELECT /*+ COALESCE(1) */ * FROM VALUES " +
          "(3, 1.0D, X'82'), (4, 2.0D, X'C280')")
      createMaterializedView("id, magnitude, CAST(raw AS STRING) AS value")
      checkAnswer(sql("SELECT id FROM pose_mv WHERE magnitude = 0.0D"), Seq(Row(1), Row(2)))
      checkAnswer(sql("SELECT count(*) FROM pose_mv WHERE magnitude = 0.0D"), Row(2L))
      checkAnswer(sql("SELECT id FROM pose_mv WHERE value = CAST(X'80' AS STRING)"), Row(1))
      checkAnswer(sql("SELECT id FROM pose_mv WHERE value = CAST(X'C280' AS STRING)"), Row(4))
    }
  }

  Seq("orc", "avro", "row").foreach {
    format =>
      test(s"bootstrap and refresh using the catalog's $format default") {
        withFileFormatCatalog(format) {
          catalogName =>
            val source = s"$catalogName.default.events"
            val view = s"$catalogName.default.pose_mv"
            val filtered = s"$catalogName.default.filtered_mv"
            withTable(source, view, filtered) {
              sql(s"CREATE TABLE $source (id INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
              sql(
                s"INSERT INTO $source SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 10), (2, 20), (3, 30)")
              val query = s"SELECT id, named_struct('value', value) AS details FROM $source"
              sql(s"CREATE MATERIALIZED VIEW $view AS $query")
              val filteredQuery = s"SELECT id, map(2, value, 1, id) AS numbered_values, " +
                s"map('z', value, 'a', id) AS named_values FROM $source WHERE id > 0"
              sql(s"CREATE MATERIALIZED VIEW $filtered AS $filteredQuery")
              checkAnswer(sql(s"SELECT * FROM $view"), sql(query).collect().toSeq)
              val catalog = spark.sessionState.catalogManager
                .catalog(catalogName)
                .asInstanceOf[WithPaimonCatalog]
                .paimonCatalog()
              val input =
                catalog
                  .getTable(Identifier.create("default", "events"))
                  .asInstanceOf[FileStoreTable]
              val target =
                catalog
                  .getTable(Identifier.create("default", "pose_mv"))
                  .asInstanceOf[FileStoreTable]
              val projected = catalog
                .getTable(Identifier.create("default", "filtered_mv"))
                .asInstanceOf[FileStoreTable]
              assert(target.coreOptions().fileFormatString() == format)
              val first = target.latestSnapshot().get()
              val firstProjected = projected.latestSnapshot().get()

              sql(s"UPDATE $source SET value = 21 WHERE id = 2")
              sql(s"DELETE FROM $source WHERE id = 1")
              sql(s"REFRESH MATERIALIZED VIEW $view")
              sql(s"REFRESH MATERIALIZED VIEW $filtered")
              checkAnswer(sql(s"SELECT * FROM $view"), Seq(Row(2, Row(21)), Row(3, Row(30))))
              checkAnswer(sql(s"SELECT * FROM $filtered"), sql(filteredQuery).collect().toSeq)
              val head = input.latestSnapshot().get()
              val latest = target.latestSnapshot().get()
              assert(latest.id() == first.id() + 1L)
              assert(latest.nextRowId() == first.nextRowId())
              assert(
                latest.refreshState().sourceSnapshots().values().asScala.toSeq == Seq(head.id()))
              val latestProjected = projected.latestSnapshot().get()
              assert(latestProjected.nextRowId() == firstProjected.nextRowId().longValue() + 1L)
              assert(latestProjected.refreshState() == latest.refreshState())
            }
        }
      }
  }

  test("reject a text catalog default that cannot preserve SQL NULL") {
    withFileFormatCatalog("text") {
      catalogName =>
        withTable("events", s"$catalogName.default.pose_mv") {
          sql(s"CREATE TABLE events (value STRING) TBLPROPERTIES ($dataEvolutionOptions)")
          sql("INSERT INTO events VALUES (NULL), ('')")
          assertCreateRejected(
            s"SELECT value FROM paimon.$dbName0.events",
            "Materialized table file format text",
            s"$catalogName.default.pose_mv")
        }
    }
  }

  test("preserve row IDs after sparse DV deletes and normal compaction") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val projection = "id, named_struct('constant', 1, 'values', array(id)) AS details"
      createMaterializedView(projection)
      assert(!sql("SELECT details FROM pose_mv").schema("details").nullable)
      sql("INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT) FROM range(192)")
      sql("INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT) FROM range(192, 384)")
      val initial = refreshAndCheck(projection)
      val targetIds = rowIds("pose_mv")
      assert(targetIds == rowIds("events"))
      sql("DELETE FROM events WHERE id % 2 = 0")
      val refreshed = refreshAndCheck(projection)
      assert(refreshed.nextRowId() == initial.nextRowId())
      val survivingIds = targetIds.filter { case (id, _) => id % 2 == 1 }
      assert(rowIds("pose_mv") == survivingIds)

      val target = table("pose_mv").copy(Map("compaction.min.file-num" -> "2").asJava)
      val coordinator = new DataEvolutionCompactCoordinator(target, false, false, refreshed)
      val messages = ArrayBuffer.empty[CommitMessage]
      intercept[EndOfScanException] {
        while (true) {
          messages ++= coordinator.plan().asScala.map(_.doCompact(target, "compact"))
        }
      }
      assert(messages.nonEmpty)
      messages ++= new DataEvolutionCompactionCommitPreparation(target, refreshed)
        .prepare(messages.asJava)
        .asScala
      val commit = target.newBatchWriteBuilder().newCommit()
      try commit.commit(messages.asJava)
      finally commit.close()

      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        sql(s"SELECT $projection FROM events").collect().toSeq)
      assert(rowIds("pose_mv") == survivingIds)
      val compacted = target.latestSnapshot().get()
      assert(compacted.commitKind() == Snapshot.CommitKind.COMPACT)
      assert(compacted.nextRowId() == initial.nextRowId())
      checkProgress(compacted, table("events").latestSnapshot().get())

      sql("DELETE FROM events WHERE id % 2 = 1")
      val emptied = refreshAndCheck(projection)
      assert(emptied.nextRowId() == compacted.nextRowId())
      sql("INSERT INTO events VALUES (384)")
      refreshAndCheck(projection)
      assert(rowIds("pose_mv") == rowIds("events"))
    }
  }

  test("refresh after MERGE, partition overwrite, partition drop, and truncate") {
    withTable("events", "changes", "pose_mv") {
      createScalarMaterialization(partitioned = true)
      insertEvents("(1, 10, 'a'), (2, 20, 'a')")
      insertEvents("(3, 30, 'b'), (4, 40, 'b')")
      val initial = refreshScalars()
      val initialIds = rowIds("pose_mv")

      sql("CREATE TABLE changes (id INT, x INT, ds STRING, op STRING)")
      sql("INSERT INTO changes VALUES (1, 11, 'a', 'u'), (3, 0, 'b', 'd'), (5, 50, 'b', 'i')")
      sql("""
            |MERGE INTO events AS t
            |USING changes AS s
            |ON t.id = s.id AND t.ds = s.ds
            |WHEN MATCHED AND s.op = 'd' THEN DELETE
            |WHEN MATCHED THEN UPDATE SET t.x = s.x
            |WHEN NOT MATCHED THEN INSERT (id, x, ds) VALUES (s.id, s.x, s.ds)
            |""".stripMargin)
      val merged = refreshScalars()
      val mergedIds = rowIds("pose_mv")
      assert(mergedIds.keySet == Set(1, 2, 4, 5))
      assert(mergedIds(2) == initialIds(2) && mergedIds(4) == initialIds(4))
      assert(mergedIds == rowIds("events"))
      assert(merged.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT score FROM pose_mv WHERE id = 1"), Row(22))

      sql("INSERT OVERWRITE events PARTITION (ds = 'a') VALUES (6, 60), (7, 70)")
      val overwritten = refreshScalars()
      val overwrittenIds = rowIds("pose_mv")
      assert(overwrittenIds.keySet == Set(4, 5, 6, 7))
      assert(overwrittenIds(4) == mergedIds(4) && overwrittenIds(5) == mergedIds(5))
      assert(overwrittenIds == rowIds("events"))
      assert(overwritten.nextRowId() == merged.nextRowId().longValue() + 2L)

      sql("ALTER TABLE events DROP PARTITION (ds = 'b')")
      val dropped = refreshScalars()
      assert(rowIds("pose_mv") == Map(6 -> overwrittenIds(6), 7 -> overwrittenIds(7)))
      assert(dropped.nextRowId() == overwritten.nextRowId())

      sql("TRUNCATE TABLE events")
      val truncated = refreshScalars()
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])
      assert(truncated.nextRowId() == dropped.nextRowId())
    }
  }

  test("rebuild after DV materialization and range sorting allocate new source row IDs") {
    withTable("events", "pose_mv") {
      createScalarMaterialization(partitioned = false)
      insertEvents("(1, 30, 'a'), (2, 20, 'a'), (3, 10, 'a')")
      insertEvents("(4, 40, 'a'), (5, 50, 'a')")
      refreshScalars()

      sql("DELETE FROM events WHERE id = 2")
      refreshScalars()
      val sourceIdsBeforeRewrite = rowIds("events")

      sql(s"CALL paimon.sys.materialize_deletion_vectors(table => '$dbName0.events')")
      refreshScalars()
      val sourceIdsAfterRewrite = rowIds("events")
      assert(sourceIdsAfterRewrite(1) != sourceIdsBeforeRewrite(1))
      assert(sourceIdsAfterRewrite(4) == sourceIdsBeforeRewrite(4))
      assert(rowIds("pose_mv") == sourceIdsAfterRewrite)

      val range = sql("SELECT min(_ROW_ID), max(_ROW_ID) FROM events WHERE id IN (1, 3)").head()
      sql(s"""
             |CALL paimon.sys.sort_data_evolution(
             |  table => '$dbName0.events',
             |  range => '[${range.getLong(0)},${range.getLong(1)}]',
             |  order_by => 'x')
             |""".stripMargin)
      refreshScalars()
      val sourceIdsAfterSort = rowIds("events")
      assert(sourceIdsAfterSort(1) > sourceIdsAfterSort(3))
      assert(sourceIdsAfterSort(1) > sourceIdsAfterRewrite(1))
      assert(sourceIdsAfterSort(4) == sourceIdsAfterRewrite(4))
      assert(rowIds("pose_mv") == sourceIdsAfterSort)
    }
  }

  test("rebuild when reassign_row_id changes row IDs without a data delta") {
    withTable("events", "pose_mv") {
      createScalarMaterialization(partitioned = true)
      insertEvents("(1, 10, 'a')")
      insertEvents("(2, 20, 'b')")
      insertEvents("(3, 30, 'a')")
      refreshScalars()
      val originalIds = rowIds("events")

      sql(s"CALL paimon.sys.reassign_row_id(table => '$dbName0.events')")
      val source = table("events")
      assert(deltaFiles(source, source.snapshotManager().latestSnapshot()).isEmpty)
      val reassignedIds = rowIds("events")
      assert(reassignedIds.keySet == originalIds.keySet && reassignedIds != originalIds)

      refreshScalars()
      assert(rowIds("pose_mv") == reassignedIds)
    }
  }

  test("refresh nested subfields and dedicated BLOB and vector files across source snapshots") {
    withTable("events", "pose_mv") {
      sql(s"""
             |CREATE TABLE events (
             |  id INT,
             |  detail STRUCT<label:STRING, weight:INT>,
             |  picture BINARY,
             |  embedding ARRAY<FLOAT>
             |) TBLPROPERTIES (
             |  $dataEvolutionOptions,
             |  'data-evolution.nested-field.enabled' = 'true',
             |  'blob-field' = 'picture',
             |  'blob.target-file-size' = '1 b',
             |  'vector.file.format' = 'parquet',
             |  'vector-field' = 'embedding',
             |  'field.embedding.vector-dim' = '2')
             |""".stripMargin)
      val projection =
        "id, detail.label AS label, detail.weight AS weight, hex(picture) AS picture_hex, embedding"
      val predicate = "detail.weight >= 0"
      createMaterializedView(projection, predicate)

      // Keep the four changes in different row-ID ranges so none can hide a missed delta.
      Seq(1, 3, 5, 7).foreach {
        first =>
          val rows = Seq(first, first + 1).map {
            id =>
              s"($id, named_struct('label','v$id','weight',${id * 10}), X'0$id', " +
                s"array($id.0f,${id * 10}.0f))"
          }
          insertEvents(rows.mkString(", "))
      }
      val initial = refreshAndCheck(projection, predicate)
      val initialIds = rowIds("pose_mv")
      val source = table("events")
      val before = source.snapshotManager().latestSnapshot()

      sql("""
            |MERGE INTO events AS t
            |USING (SELECT 1 AS id, 'new' AS label) AS s
            |ON t.id = s.id
            |WHEN MATCHED THEN UPDATE SET t.detail.label = s.label
            |""".stripMargin)
      val nested = deltaFiles(source, source.snapshotManager().latestSnapshot())
      assert(nested.flatMap(_.writeCols().asScala).toSet == Set("detail.label"))

      sql("UPDATE events SET picture = X'CAFE' WHERE id = 3")
      val blobs = deltaFiles(source, source.snapshotManager().latestSnapshot())
      assert(blobs.nonEmpty && blobs.forall(file => isBlobFile(file.fileName())))

      sql("UPDATE events SET embedding = array(501.0f, 502.0f) WHERE id = 5")
      val vectors = deltaFiles(source, source.snapshotManager().latestSnapshot())
      assert(vectors.nonEmpty && vectors.forall(file => isVectorStoreFile(file.fileName())))

      val beforeDelete = source.snapshotManager().latestSnapshot()
      sql("DELETE FROM events WHERE id = 7")
      val head = source.snapshotManager().latestSnapshot()
      assert(head.id() == before.id() + 4L)
      assert(head.nextRowId() == before.nextRowId())
      assert(
        deltaFiles(source, head).isEmpty && head.indexManifest() != beforeDelete.indexManifest())
      checkProgress(initial, before)

      val refreshed = refreshAndCheck(projection, predicate)
      val updatedIds = rowIds("pose_mv")
      Seq(2, 4, 6, 8).foreach(id => assert(updatedIds(id) == initialIds(id)))
      Seq(1, 3, 5).foreach(id => assert(updatedIds(id) >= initial.nextRowId().longValue()))
      assert(refreshed.nextRowId() == initial.nextRowId().longValue() + 3L)
      checkAnswer(sql("SELECT label, weight FROM pose_mv WHERE id = 1"), Row("new", 10))
      checkAnswer(sql("SELECT picture_hex FROM pose_mv WHERE id = 3"), Row("CAFE"))
      checkAnswer(sql("SELECT embedding FROM pose_mv WHERE id = 5"), Row(Seq(501.0f, 502.0f)))
      checkAnswer(sql("SELECT id FROM pose_mv WHERE id = 7"), Seq.empty[Row])
    }
  }

  test("parse materialized view clauses and reject duplicates") {
    val select = "SELECT k, v /* keep this text */ FROM paimon.test.ddl_source"
    val partition = "PARTITIONED BY (v, k)"
    val comment = """COMMENT 'daily\tmetrics'"""
    val properties =
      """TBLPROPERTIES (a.b 12.00, `x-y`=TrUe, 'escaped\tkey'='it\'s ready',
        |'K'=FALSE, 'k'='-1')""".stripMargin
    val expectedProperties = Map(
      "a.b" -> "12.00",
      "x-y" -> "true",
      "escaped\tkey" -> "it's ready",
      "K" -> "false",
      "k" -> "-1")

    val parser = spark.sessionState.sqlParser
    def mv(clauses: String): CreatePaimonMaterializedViewCommand =
      parser
        .parsePlan(s"CREATE MATERIALIZED VIEW paimon.test.parsed_mv $clauses AS $select")
        .asInstanceOf[CreatePaimonMaterializedViewCommand]

    assert(
      mv("") == CreatePaimonMaterializedViewCommand(
        Seq("paimon", "test", "parsed_mv"),
        select,
        Nil,
        false,
        None,
        Map.empty))
    assert(mv(partition).partitionColumns == Seq("v", "k"))
    assert(mv(comment).comment.contains("daily\tmetrics"))
    assert(mv(properties).properties == expectedProperties)
    Seq(s"$partition $comment $properties", s"$properties $comment $partition").foreach {
      clauses =>
        val parsed = mv(clauses)
        assert(parsed.definition == select)
        assert(parsed.partitionColumns == Seq("v", "k"))
        assert(parsed.comment.contains("daily\tmetrics"))
        assert(parsed.properties == expectedProperties)
    }

    Seq(partition, comment, properties).foreach {
      clause => intercept[PaimonParseException](mv(s"$clause $clause"))
    }
    Seq(("'a.b'", "a.b", "a.b"), ("`a`.`b`", "`a.b`", "a.b"), ("'k'", "'k'", "k")).foreach {
      case (first, second, key) =>
        assert(mv(s"TBLPROPERTIES ($first='1')").properties == Map(key -> "1"))
        assert(mv(s"TBLPROPERTIES ($second='2')").properties == Map(key -> "2"))
        val error = intercept[PaimonParseException](mv(s"TBLPROPERTIES ($first='1', $second='2')"))
        assert(error.getMessage.contains(s"Duplicate property key: $key"))
    }
    intercept[PaimonParseException](mv("TBLPROPERTIES ('k'=-1)"))
    val literal = "${mv_test_number}"
    withSparkSQLConf("mv_test_number" -> "7") {
      val definition = s"$select WHERE k = $literal"
      val unresolved = parser
        .parsePlan(
          s"CREATE MATERIALIZED VIEW parsed_mv COMMENT '$literal' TBLPROPERTIES ('biz.input'='$literal') AS $definition")
        .asInstanceOf[CreatePaimonMaterializedViewCommand]
      assert(unresolved.definition == definition)
      assert(unresolved.comment.contains(literal))
      assert(unresolved.properties == Map("biz.input" -> literal))
    }
  }

  test("retain user storage properties and normalize fixed materialized view options") {
    val normalize = SparkMaterializedView.validateAndNormalizeProperties _
    val required = Map(
      "bucket" -> "-1",
      "row-tracking.enabled" -> "true",
      "data-evolution.enabled" -> "true",
      "deletion-vectors.enabled" -> "true")
    val properties = normalize(Map("file.format" -> "orc", "row-tracking.enabled" -> "TRUE"))
    assert(properties == required + ("file.format" -> "orc"))

    val permitted = Map(
      "scan.mode" -> "latest",
      "log.scan" -> "latest-delta",
      "stream-scan-mode" -> "file-monitor",
      "COMMENT" -> "case-sensitive",
      "materialized-tablex.note" -> "business",
      "field.x.vector-dim-extra" -> "business"
    )
    val explicit = Map(
      "bucket" -> "-01",
      "row-tracking.enabled" -> "TrUe",
      "data-evolution.enabled" -> "TrUe",
      "deletion-vectors.enabled" -> "TrUe")
    assert(normalize(permitted ++ explicit) == permitted ++ required)
  }

  test("reject invalid materialized view properties") {
    def reject(fragment: String, settings: (String, String)*): Unit = {
      val error = intercept[IllegalArgumentException] {
        SparkMaterializedView.validateAndNormalizeProperties(settings.toMap)
      }
      assert(error.getMessage.contains(fragment), s"$settings: ${error.getMessage}")
    }

    val forbidden =
      """provider comment location owner external is_managed_location primary-key partition bucket-key
        |branch path table.type type materialized-table.definition-query materialized-table.custom
        |partition.expiration-time blob-field
        |blob-descriptor-field blob.stored-descriptor-fields blob-view-field blob-as-descriptor
        |vector-field field.a.b.vector-dim scan.fallback-snapshot-branch scan.fallback-delta-branch""".stripMargin
        .split("\\s+")
    forbidden.foreach(key => reject(s"does not support property '$key'", key -> "x"))
    val selectors =
      """scan.snapshot-id scan.tag-name scan.watermark scan.timestamp scan.timestamp-millis
        |log.scan.timestamp-millis scan.version""".stripMargin.split("\\s+")
    selectors.foreach {
      key =>
        reject(
          s"Option '$key' can only be used as a dynamic option",
          key -> "1",
          "scan.mode" -> "latest")
    }

    reject("requires 'bucket' to be -1", "bucket" -> "2")
    reject("Could not parse value '4294967295' for key 'bucket'", "bucket" -> "4294967295")
    Seq("row-tracking.enabled", "data-evolution.enabled", "deletion-vectors.enabled").foreach {
      key =>
        reject(s"requires '$key' to be true", key -> "false")
        reject(s"Could not parse value 'yes' for key '$key'", key -> "yes")
    }

    reject("current branch head", "incremental-to-auto-tag" -> "daily")
    reject("file format csv", "file.format" -> "csv")
    reject("single branch", "chain-table.enabled" -> "true")
    reject("single branch", "scan.primary-branch" -> "primary")
    reject("single branch", "scan.fallback-branch" -> "backup")
    reject("current branch head", "scan.mode" -> "latest-delta")
    reject("per-user query policies", "query-auth.enabled" -> "true")
    reject("cannot skip lost or corrupt", "scan.ignore-lost-files" -> "true")
    reject("cannot skip lost or corrupt", "scan.ignore-corrupt-files" -> "true")
    reject("target cannot use 'scan.bucket'", "scan.bucket" -> "1")
    reject("target cannot use 'scan.bucket'", "scan.bucket" -> "0")
  }

  test("create and refresh a materialized view with comments and table properties") {
    val catalogName = "mv_metadata_options"
    withOptionsDatabase(catalogName) {
      val optionsCatalog =
        spark.sessionState.catalogManager.currentCatalog.asInstanceOf[SparkCatalog]
      sql(s"CREATE TABLE metric_events (k INT, v INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE metric_dim (k INT, label STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      sql("INSERT INTO metric_events VALUES (1, 10), (1, 20), (2, 40)")
      sql("INSERT INTO metric_dim VALUES (1, 'A'), (2, 'B')")
      val definition = "SELECT k, AVG(v) AS mean_v FROM metric_events GROUP BY k"

      val rejected = "CREATE MATERIALIZED VIEW rejected_mv"
      Seq(
        "'comment'='reserved'" -> "does not support property 'comment'",
        "'scan.snapshot-id'='1'" -> "can only be used as a dynamic option",
        "'bucket'='2'" -> "requires 'bucket' to be -1",
        "'scan.mode'='latest-delta'" -> "current branch head",
        "'scan.bucket'='1'" -> "target cannot use 'scan.bucket'",
        "'snapshot.num-retained.min'='0'" -> "should be at least 1"
      ).foreach {
        case (property, message) =>
          failWith(message)(sql(s"$rejected TBLPROPERTIES ($property) AS $definition"))
          assertMissing(optionsCatalog, dbName0, "rejected_mv")
      }
      withSparkSQLConf(
        s"spark.paimon.$catalogName.$dbName0.rejected_mv.scan.ignore-lost-files" -> "true") {
        failWith("cannot skip lost or corrupt")(sql(s"$rejected AS $definition"))
        assertMissing(optionsCatalog, dbName0, "rejected_mv")
      }

      val literal = "${mv_test_number}"
      val comment = s"daily $literal"
      withSparkSQLConf("spark.sql.variable.substitute" -> "true", "mv_test_number" -> "7") {
        sql(s"""CREATE MATERIALIZED VIEW metric_mv PARTITIONED BY (k) COMMENT '$comment'
               |TBLPROPERTIES ('biz.team'='search', 'biz.token'='$literal', 'file.format'='OrC')
               |AS $definition""".stripMargin)
      }
      checkAnswer(sql("SELECT * FROM metric_mv"), Seq(Row(1, 15.0), Row(2, 40.0)))
      val mv = table("metric_mv")
      assert(mv.partitionKeys().asScala.toSeq == Seq("k"))
      checkFormat(mv, "orc")
      val metadata = mv.schema().options().asScala.toMap
      assert(requiredOptions.forall { case (key, value) => metadata(key) == value })
      assert(metadata("materialized-table.definition-query") == definition)
      assert(metadata("biz.team") == "search" && metadata("biz.token") == literal)
      assert(mv.schema().comment() == comment)
      assert(loaded(optionsCatalog, dbName0, "metric_mv").properties().get("comment") == comment)
      assert(sql("DESCRIBE TABLE EXTENDED metric_mv").collect().exists {
        row => row.getString(0) == "Comment" && row.getString(1) == comment
      })
      val shown = sql("SHOW TBLPROPERTIES metric_mv").collect()
      assert(shown.contains(Row("biz.team", "search")))
      assert(!shown.exists(_.getString(0) == "comment"))

      sql(s"""CREATE MATERIALIZED VIEW no_comment_mv TBLPROPERTIES ('snapshot.num-retained.min'='5')
             |AS $definition""".stripMargin)
      assert(!loaded(optionsCatalog, dbName0, "no_comment_mv").properties().containsKey("comment"))
      val noComment = table("no_comment_mv")
      assert(noComment.schema().options().get("snapshot.num-retained.min") == "5")
      checkFormat(noComment, "row")
      sql(s"CREATE MATERIALIZED VIEW empty_comment_mv COMMENT '' AS $definition")
      assert(loaded(optionsCatalog, dbName0, "empty_comment_mv").properties().get("comment") == "")

      val groupedDefinition =
        s"""SELECT g.k, g.n, d.label
           |FROM (SELECT k, COUNT(*) AS n FROM $catalogName.$dbName0.metric_events GROUP BY k) g
           |JOIN $catalogName.$dbName0.metric_dim d ON g.k = d.k""".stripMargin
      sql(s"""CREATE MATERIALIZED VIEW grouped_mv COMMENT 'group counts'
             |TBLPROPERTIES ('biz.team'='analytics', 'file.format'='OrC')
             |AS $groupedDefinition""".stripMargin)
      checkFormat(table("grouped_mv"), "orc")
      val intermediate = table("grouped_mv__mv_groups")
      checkFormat(intermediate, "orc")
      assert(!intermediate.comment().isPresent)
      assert(!intermediate.schema().options().containsKey("biz.team"))
      checkAnswer(sql("SELECT * FROM grouped_mv"), Seq(Row(1, 2L, "A"), Row(2, 1L, "B")))

      val first = head(mv).id()
      sql("INSERT INTO metric_events VALUES (1, 30)")
      withSparkSQLConf(s"spark.paimon.$catalogName.$dbName0.metric_events.scan.bucket" -> "0") {
        failWith("source cannot use 'scan.bucket'") {
          sql("REFRESH MATERIALIZED VIEW metric_mv")
        }
      }
      assert(head(table("metric_mv")).id() == first)
      sql("REFRESH MATERIALIZED VIEW metric_mv")
      val refreshed = table("metric_mv")
      assert(head(refreshed).id() > first)
      checkAnswer(sql("SELECT * FROM metric_mv"), Seq(Row(1, 20.0), Row(2, 40.0)))
      assert(refreshed.schema().options().asScala.toMap == metadata)
      assert(refreshed.schema().comment() == comment)
    }
  }

  private val scalarProjection = "id, x * 2 AS score, ds"

  private def createScalarMaterialization(partitioned: Boolean): Unit = {
    val partitions = if (partitioned) "PARTITIONED BY (ds)" else ""
    sql(s"""
           |CREATE TABLE events (id INT, x INT, ds STRING)
           |$partitions TBLPROPERTIES ($dataEvolutionOptions)
           |""".stripMargin)
    createMaterializedView(scalarProjection)
  }

  private def createMaterializedView(projection: String, predicate: String = ""): Unit = {
    val where = if (predicate.isEmpty) "" else s" WHERE $predicate"
    sql(s"CREATE MATERIALIZED VIEW pose_mv AS SELECT $projection FROM events$where")
  }

  private def insertEvents(rows: String): Unit = {
    sql(s"INSERT INTO events SELECT /*+ COALESCE(1) */ * FROM VALUES $rows")
  }

  private def refreshScalars(): Snapshot = refreshAndCheck(scalarProjection)

  private def withFileFormatCatalog(format: String)(testBody: String => Unit): Unit = {
    withTempDir {
      warehouse =>
        val catalog = s"${format}_catalog"
        withSparkSQLConf(
          s"spark.sql.catalog.$catalog" -> classOf[SparkCatalog].getName,
          s"spark.sql.catalog.$catalog.warehouse" -> warehouse.getCanonicalPath,
          s"spark.sql.catalog.$catalog.table-default.file.format" -> format
        ) {
          sql(s"CREATE DATABASE IF NOT EXISTS $catalog.default")
          testBody(catalog)
        }
    }
  }

  private def assertCreateRejected(
      definition: String,
      message: String,
      view: String = "pose_mv"): Unit = {
    val failure = intercept[Exception] {
      sql(s"CREATE MATERIALIZED VIEW $view AS $definition").collect()
    }
    assert(
      Iterator
        .iterate[Throwable](failure)(_.getCause)
        .takeWhile(_ != null)
        .exists(error => Option(error.getMessage).exists(_.contains(message))))
    assert(!spark.catalog.tableExists(view))
  }

  private def refreshAndCheck(projection: String, predicate: String = ""): Snapshot = {
    val head = table("events").snapshotManager().latestSnapshot()
    val target = table("pose_mv")
    val previous = target.snapshotManager().latestSnapshot()
    sql("REFRESH MATERIALIZED VIEW pose_mv")
    val where = if (predicate.isEmpty) "" else s" WHERE $predicate"
    val expected = sql(s"SELECT $projection FROM events VERSION AS OF ${head.id()}$where")
    checkAnswer(sql("SELECT * FROM pose_mv"), expected.collect().toSeq)

    val refreshed = target.snapshotManager().latestSnapshot()
    assert(refreshed.id() == previous.id() + 1L)
    checkProgress(refreshed, head)
    refreshed
  }

  private def checkProgress(target: Snapshot, source: Snapshot): Unit = {
    val sourceTable = table("events")
    val sourceId = sourceTable.name()
    val progress = target.refreshState()
    assert(progress.sourceSnapshots().asScala.toMap == Map(sourceId -> Long.box(source.id())))
  }

  private def rowIds(name: String, field: String = ROW_ID.name()): Map[Int, Long] = {
    val dataTable = table(name)
    val readType = rowTypeWithRowId(dataTable.rowType()).project(Seq("id", field).asJava)
    val builder = dataTable.newReadBuilder().withReadType(readType)
    val rows = new RecordReaderIterator(builder.newRead().createReader(builder.newScan().plan()))
    try rows.asScala.map(row => row.getInt(0) -> row.getLong(1)).toMap
    finally rows.close()
  }

  private val dataEvolutionOptions = """
                                       |'bucket' = '-1',
                                       |'row-tracking.enabled' = 'true',
                                       |'data-evolution.enabled' = 'true',
                                       |'deletion-vectors.enabled' = 'true',
                                       |'write-only' = 'true'
                                       |""".stripMargin

  private def table(name: String): FileStoreTable =
    paimonCatalog.getTable(Identifier.create(dbName0, name)).asInstanceOf[FileStoreTable]

  private def writtenColumns(table: FileStoreTable, snapshot: Snapshot): Set[Int] = {
    deltaFiles(table, snapshot)
      .flatMap(
        file => DataEvolutionUtils.fileFieldIds(table.schema(), file).asScala.map(_.intValue()))
      .toSet
  }

  private def deltaFiles(table: FileStoreTable, snapshot: Snapshot): Seq[DataFileMeta] = {
    val manifest = table.store().manifestFileFactory().create()
    table
      .store()
      .manifestListFactory()
      .create()
      .readDeltaManifests(snapshot)
      .asScala
      .flatMap(
        meta =>
          manifest.read(meta.fileName(), meta.fileSize(), null, null, _ => true, _ => true).asScala)
      .map(_.file())
      .toList
  }

  private def withOptionsDatabase(catalogName: String)(test: => Unit): Unit = {
    withTempDir {
      warehouse =>
        val prefix = s"spark.sql.catalog.$catalogName"
        withSparkSQLConf(
          prefix -> classOf[SparkCatalog].getName,
          s"$prefix.warehouse" -> warehouse.getCanonicalPath,
          s"$prefix.table-default.file.format" -> "row",
          s"$prefix.table-default.bucket" -> "4",
          s"$prefix.table-default.deletion-vectors.enabled" -> "false"
        ) {
          val manager = spark.sessionState.catalogManager
          val originalCatalog = manager.currentCatalog.name()
          val originalNamespace = manager.currentNamespace
          try {
            sql(s"CREATE DATABASE IF NOT EXISTS $catalogName.$dbName0")
            sql(s"USE $catalogName.$dbName0")
            test
          } finally {
            manager.setCurrentCatalog(originalCatalog)
            manager.setCurrentNamespace(originalNamespace)
          }
        }
    }
  }

  private def loaded(catalog: SparkCatalog, db: String, name: String): Table =
    catalog.loadTable(SparkIdentifier.of(Array(db), name))

  private def assertMissing(catalog: SparkCatalog, db: String, name: String): Unit = {
    val filesystem =
      DelegateCatalog.rootCatalog(catalog.paimonCatalog()).asInstanceOf[FileSystemCatalog]
    val path = filesystem.getTableLocation(Identifier.create(db, name))
    assert(!catalog.tableExists(SparkIdentifier.of(Array(db), name)))
    assert(!fileIO.exists(path), s"Table directory survived: $path")
  }

  private val requiredOptions = Map(
    "bucket" -> "-1",
    "row-tracking.enabled" -> "true",
    "data-evolution.enabled" -> "true",
    "deletion-vectors.enabled" -> "true")

  private def head(table: FileStoreTable): Snapshot = table.snapshotManager().latestSnapshot()

  private def failWith(fragment: String)(operation: => Any): Unit = {
    val error = intercept[Exception](operation)
    val messages = Iterator
      .iterate[Throwable](error)(_.getCause)
      .takeWhile(_ != null)
      .flatMap(e => Option(e.getMessage))
      .mkString("\n")
    assert(messages.contains(fragment), messages)
  }

  private def checkFormat(table: FileStoreTable, expected: String): Unit = {
    assert(table.coreOptions().fileFormatString() == expected)
    val formats = deltaFiles(table, head(table)).map(_.fileFormat()).toSet
    assert(formats == Set(expected))
  }
}
