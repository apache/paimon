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
import org.apache.paimon.data.{GenericRow, Timestamp}
import org.apache.paimon.fs.Path
import org.apache.paimon.io.DataFileMeta
import org.apache.paimon.schema.Schema
import org.apache.paimon.spark.{PaimonSparkTestBase, SparkTable}
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.types.{DataType, DataTypes}

import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.{DataFrame, PaimonUtils}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.paimon.Utils

import java.util.concurrent.atomic.AtomicLong

import scala.collection.JavaConverters._

abstract class DataEvolutionMaterializedQueryTestBase extends PaimonSparkTestBase {

  protected def createView(definition: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW pose_mv AS $definition")

  protected def targetSql(query: String): DataFrame = {
    val name = "materialized_rows_with_ids"
    val relation = DataSourceV2Relation.create(SparkTable(table("pose_mv")), None, None)
    PaimonUtils.createDataset(spark, relation.withMetadataColumns()).createOrReplaceTempView(name)
    try sql(query.replace("pose_mv", name))
    finally spark.catalog.dropTempView(name)
  }

  protected def checkQueryRefresh(
      fields: String,
      definition: String,
      sources: Seq[String]): Snapshot = {
    sql("REFRESH MATERIALIZED VIEW pose_mv")
    checkAnswer(sql(s"SELECT $fields FROM pose_mv"), sql(definition).collect().toSeq)
    val snapshot = targetSnapshot
    checkSourcePositions(snapshot, sources)
    snapshot
  }

  protected def targetSnapshot: Snapshot = table("pose_mv").snapshotManager().latestSnapshot()

  protected def checkSourcePositions(snapshot: Snapshot, sources: Seq[String]): Unit = {
    val current = sources.map {
      name =>
        val source = table(name)
        sourceIdentity(source) -> (source, Option(source.snapshotManager().latestSnapshot()))
    }
    val state = snapshot.refreshState()
    val positions = current.map { case (identity, (_, head)) => identity -> head.fold(0L)(_.id()) }
    assert(state.sourceSnapshots().asScala.toMap == positions.toMap)
    val uuids = current.flatMap {
      case (identity, (_, head)) => head.map(value => identity -> value.uuid())
    }
    assert(state.sourceSnapshotUuids().asScala.toMap == uuids.toMap)
    assert(state.sourceSchemaVersions().asScala.keySet == current.map(_._1).toSet)
    current.foreach {
      case (identity, (source, _)) =>
        assert(state.sourceSchemaVersions().get(identity).startsWith(s"${source.schema().id()}:"))
    }
  }

  protected def checkQueryRefreshWithoutFile(
      source: String,
      file: String,
      definition: String): Snapshot = {
    val input = table(source)
    val refreshed = withUnavailableDataFile(input, file) {
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      table("pose_mv").snapshotManager().latestSnapshot()
    }
    assert(checkQueryRefresh("*", definition, Seq(source)).id() == refreshed.id())
    refreshed
  }

  protected def refreshOutputRows(): Long = refreshRowsAndSplits()._1

  protected def refreshRowsAndSplits(): (Long, Long) = {
    val outputRows = new AtomicLong()
    val splits = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit = {
        event.taskInfo.accumulables.foreach {
          metric =>
            if (metric.name.contains("number of output rows")) {
              metric.update.foreach(value => outputRows.addAndGet(value.toString.toLong))
            } else if (metric.name.contains("number of splits read")) {
              metric.update.foreach(value => splits.addAndGet(value.toString.toLong))
            }
        }
      }
    }
    Utils.waitUntilEventEmpty(spark)
    spark.sparkContext.addSparkListener(listener)
    try {
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      Utils.waitUntilEventEmpty(spark)
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
    (outputRows.get(), splits.get())
  }

  protected def insertEvents(rows: String): Unit = {
    sql(s"INSERT INTO events SELECT /*+ COALESCE(1) */ * FROM VALUES $rows")
  }

  protected def withUnavailableDataFile[A](table: FileStoreTable, name: String)(f: => A): A = {
    val fileIO = table.fileIO()
    val original =
      fileIO.listFiles(table.location(), true).find(_.getPath.getName == name).get.getPath
    val saved = new Path(table.location(), "unrelated-data-backup")
    assert(fileIO.rename(original, saved))
    try {
      f
    } finally {
      assert(fileIO.rename(saved, original))
    }
  }

  protected def createTimestampEvents(timestampType: DataType): Unit = {
    val schema = Schema
      .newBuilder()
      .column("id", DataTypes.INT())
      .column("captured_at", timestampType)
      .column("value", DataTypes.INT())
      .option("file.format", "row")
      .option("bucket", "-1")
      .option("row-tracking.enabled", "true")
      .option("data-evolution.enabled", "true")
      .option("deletion-vectors.enabled", "true")
      .option("write-only", "true")
      .build()
    paimonCatalog.createTable(Identifier.create(dbName0, "events"), schema, false)
    val builder = table("events").newBatchWriteBuilder()
    def append(rows: GenericRow*): Unit = {
      val write = builder.newWrite()
      val commit = builder.newCommit()
      try {
        rows.foreach(row => write.write(row))
        commit.commit(write.prepareCommit())
      } finally {
        write.close()
        commit.close()
      }
    }
    // The first two IDs share a Spark microsecond but have different physical timestamp values.
    append(
      GenericRow.of(Int.box(1), Timestamp.fromEpochMillis(0, 100), Int.box(10)),
      GenericRow.of(Int.box(3), Timestamp.fromEpochMillis(1000, 300), Int.box(90)))
    append(GenericRow.of(Int.box(2), Timestamp.fromEpochMillis(0, 700), Int.box(20)))
  }

  protected def deleteWithDv(id: Int, name: String = "events"): Unit = {
    val source = table(name)
    val before = source.snapshotManager().latestSnapshot()
    sql(s"DELETE FROM $name WHERE id = $id")
    val after = source.snapshotManager().latestSnapshot()
    assert(deltaFiles(source, after).isEmpty)
    assert(after.indexManifest() != before.indexManifest())
  }

  protected def sourceIdentity(source: FileStoreTable): String =
    s"${source.uuid()}@${source.snapshotManager().branch()}"

  protected def checkCheckpoint(target: Snapshot, source: Snapshot): Unit = {
    val identity = sourceIdentity(table("events"))
    assert(target.refreshState().sourceSnapshots().get(identity) == source.id())
    assert(target.refreshState().sourceSnapshotUuids().get(identity) == source.uuid())
    assert(target.refreshState().sourceSchemaVersions().containsKey(identity))
  }

  protected val dataEvolutionOptions = """
                                         |'bucket' = '-1',
                                         |'row-tracking.enabled' = 'true',
                                         |'data-evolution.enabled' = 'true',
                                         |'deletion-vectors.enabled' = 'true',
                                         |'write-only' = 'true'
                                         |""".stripMargin

  protected def table(name: String): FileStoreTable =
    paimonCatalog.getTable(Identifier.create(dbName0, name)).asInstanceOf[FileStoreTable]

  protected def deltaFiles(table: FileStoreTable, snapshot: Snapshot): Seq[DataFileMeta] = {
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
}
