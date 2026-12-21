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
import org.apache.paimon.append.dataevolution.DataEvolutionRowIdReassigner
import org.apache.paimon.globalindex.{CentroidIndexFile, CentroidIndexMeta}
import org.apache.paimon.index.{DataEvolutionIndexSourceMeta, IndexFileMeta}
import org.apache.paimon.manifest.ManifestCommittable
import org.apache.paimon.options.Options
import org.apache.paimon.predicate.{Predicate, PredicateBuilder, TextMatch, VectorDistanceRange}
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.spark.globalindex.{CentroidGlobalIndexTopoBuilder, CentroidIndexFieldAppender, CentroidIndexFields}
import org.apache.paimon.spark.utils.SparkProcedureUtils
import org.apache.paimon.table.sink.CommitCallback
import org.apache.paimon.table.source.{RawVectorSearchSplit, VectorSearchBuilderImpl}
import org.apache.paimon.vector.index.VectorTrainingModelIO

import org.apache.commons.io.FileUtils
import org.apache.spark.sql.Row

import java.io.File
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets

import scala.collection.JavaConverters._

/** End-to-end centroid build over nonzero, disjoint source row-ID ranges. */
class CentroidVectorIndexTest extends PaimonSparkTestBase {

  private def runSql(statement: String): Seq[Row] = spark.sql(statement).collect().toSeq

  test("centroid interchange tables omit empty shards and carry canonical metrics") {
    val bitmapTable = "centroid_bitmap"
    val metricsTable = "centroid_metrics"
    withTable(bitmapTable, metricsTable) {
      val properties =
        """'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
          |'file.format'='parquet', 'vector-index.search-mode'='detail',
          |'global-index.column-update-action'='THROW_ERROR'""".stripMargin
      spark.sql(s"""CREATE TABLE $bitmapTable (id INT, v ARRAY<FLOAT>, status INT, p INT)
                   |PARTITIONED BY (p) TBLPROPERTIES ($properties)""".stripMargin)
      // Use a nonzero build schema ID in the manifest.
      spark.sql(s"ALTER TABLE $bitmapTable ADD COLUMNS (note STRING)")
      spark.sql(s"""INSERT INTO $bitmapTable VALUES
                   |(0, array(1.0f,0.0f), 0, 0, NULL),
                   |(1, array(1.0f,0.0f), 9, 0, NULL),
                   |(2, array(1.0f,0.0f), NULL, 0, NULL),
                   |(3, array(1.0f,0.0f), 0, 0, NULL)""".stripMargin)
      spark.sql(s"INSERT INTO $bitmapTable VALUES (4, NULL, 9, 1, NULL)")
      val paddedL2 = "\u00a0l2\u00a0"
      spark
        .sql(
          s"""CALL sys.create_global_index(table=>'$dbName0.$bitmapTable', index_column=>'v',
             |index_type=>'ivf-flat', partitions=>'p=0', extra_fields=>'{"id":"bitmap","status":"bitmap"}',
             |options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=$paddedL2,ivf-flat.centroid.nlist=2,ivf-flat.nlist=1,ivf-flat.train.sample-ratio=1')""".stripMargin)
        .collect()

      runSql(
        s"""CALL sys.create_global_index(table=>'$dbName0.$bitmapTable', index_column=>'v',
           |index_type=>'ivf-flat', partitions=>'p=1',
           |options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=$paddedL2')""".stripMargin)

      spark.sql(s"""CREATE TABLE $metricsTable
                   |(id INT, pq ARRAY<FLOAT>, cos ARRAY<FLOAT>, ip ARRAY<FLOAT>)
                   |TBLPROPERTIES ($properties)""".stripMargin)
      spark.sql(s"""INSERT INTO $metricsTable SELECT id, v, v, v FROM (
                   |SELECT CAST(id AS INT) AS id,
                   |array(CAST(CASE id WHEN 0 THEN 1 WHEN 1 THEN 10 ELSE 0 END AS FLOAT),
                   |CAST(CASE id WHEN 0 THEN 0 WHEN 1 THEN 0.1 ELSE 100 + id END AS FLOAT)) AS v
                   |FROM range(0, 512, 1, 1))""".stripMargin)
      Seq(
        ("pq", "ivf-pq", "l2", 1),
        ("cos", "ivf-flat", "cosine", 2),
        ("ip", "ivf-flat", "inner_product", 2)).foreach {
        case (column, kind, metric, outer) =>
          val local = if (kind == "ivf-pq") "64,ivf-pq.pq.m=1" else "1"
          spark
            .sql(
              s"""CALL sys.create_global_index(table=>'$dbName0.$metricsTable',
                 |index_column=>'$column', index_type=>'$kind',
                 |options=>'$kind.sharding=centroid,$kind.dimension=2,$kind.metric=$metric,$kind.centroid.nlist=$outer,$kind.nlist=$local,$kind.train.sample-ratio=1')""".stripMargin)
            .collect()
      }

      val table = loadTable(bitmapTable)
      val files = table
        .store()
        .newIndexFileHandler()
        .scan(table.snapshotManager().latestSnapshot(), "ivf-flat")
        .asScala
        .map(_.indexFile())
      val routers = files.filter(CentroidIndexMeta.isRoutingModel)
      assert(routers.map(_.fileSize() == 0).toSet == Set(true, false))
      val paths = table.store().pathFactory().globalIndexFileFactory()
      assert(
        routers.forall(file => table.fileIO().getFileSize(paths.toPath(file)) == file.fileSize()))
      assert(
        routers
          .map(file => ByteBuffer.wrap(file.globalIndexMeta().indexMeta()).getInt(10))
          .toSet == Set(0, 2))
      assert(routers.forall(
        file =>
          new String(file.globalIndexMeta().indexMeta().drop(30), StandardCharsets.UTF_8) == "l2"))
      val shards = files.filterNot(
        file => CentroidIndexMeta.isRoutingModel(file) || CentroidIndexMeta.isScalarIndex(file))
      assert(shards.size == 1)
      assert(shards.head.rowCount() == 4)
      val shardDescriptor = ByteBuffer.wrap(shards.head.globalIndexMeta().indexMeta())
      assert(shardDescriptor.getLong(14) == 0L)
      assert(shardDescriptor.getLong(22) == shards.head.globalIndexMeta().rowRange().count())
      assert(shardDescriptor.getInt(30) == 1)
      assert(
        files
          .filter(CentroidIndexMeta.isScalarIndex)
          .map(file => ByteBuffer.wrap(file.globalIndexMeta().indexMeta()).getInt(10))
          .toSet == Set(0, 2))

      sys.env.get("PAIMON_JAVA_CENTROID_FIXTURE").foreach {
        directory =>
          Seq(bitmapTable, metricsTable).foreach {
            name =>
              FileUtils.copyDirectory(
                new File(tempDBDir, s"$dbName0.db/$name"),
                new File(directory, s"$dbName0.db/$name"))
          }
      }
    }
  }

  test("centroid build rejects an invalid metric for an all-null range") {
    withTable("T") {
      spark.sql("""CREATE TABLE T (id INT, v ARRAY<FLOAT>)
                  |TBLPROPERTIES ('bucket'='-1', 'row-tracking.enabled'='true',
                  |'data-evolution.enabled'='true')""".stripMargin)
      spark.sql("INSERT INTO T VALUES (0, NULL)")
      val snapshotId = loadTable("T").snapshotManager().latestSnapshot().id()

      val error = intercept[Exception] {
        spark
          .sql(
            s"""CALL sys.create_global_index(table=>'$dbName0.T', index_column=>'v',
               |index_type=>'ivf-flat',
               |options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=cosne')""".stripMargin)
          .collect()
      }
      assert(
        Iterator
          .iterate[Throwable](error)(_.getCause)
          .takeWhile(_ != null)
          .exists(
            e => Option(e.getMessage).exists(_.contains("Unsupported distance metric: cosne"))))
      assert(loadTable("T").snapshotManager().latestSnapshot().id() == snapshotId)
    }
  }

  private def assertMissingVectors(build: => Unit): Unit = {
    val error = intercept[Exception](build)
    assert(
      Iterator
        .iterate[Throwable](error)(_.getCause)
        .takeWhile(_ != null)
        .exists(e => Option(e.getMessage).exists(_.contains("at least one non-null vector"))))
  }

  test("centroid scalar fields require a non-null vector in each new range") {
    withTable("T") {
      runSql(
        """CREATE TABLE T (id INT, v ARRAY<FLOAT>, content STRING) TBLPROPERTIES (
          |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true')""".stripMargin)
      runSql("INSERT INTO T VALUES (0, NULL, 'unused')")
      val table = loadTable("T")
      val snapshot = table.snapshotManager().latestSnapshotId()
      def build(indexType: String): Unit = {
        runSql(
          s"""CALL sys.create_global_index(table=>'test.T', index_column=>'v', index_type=>'ivf-flat',
             |extra_fields=>'{"content":"$indexType"}',
             |options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.centroid.nlist=1')""".stripMargin)
      }
      for (indexType <- Seq("bitmap", "full-text")) {
        assertMissingVectors(build(indexType))
        assert(table.snapshotManager().latestSnapshotId() == snapshot)
      }

      // A null scalar value is valid when its vector is present.
      runSql("INSERT INTO T VALUES (1, array(1.0f, 0.0f), NULL)")
      for (indexType <- Seq("bitmap", "full-text")) {
        build(indexType)
        val files = table
          .store()
          .newIndexFileHandler()
          .scan(table.snapshotManager().latestSnapshot(), "ivf-flat")
          .asScala
          .map(_.indexFile())
        assert(files.size == 3)
        val scalar = files.filter(CentroidIndexMeta.isScalarIndex)
        assert(scalar.size == 1 && scalar.head.rowCount() == 1L && scalar.head.fileSize() > 0L)
        assert(CentroidIndexMeta.isFullTextIndex(scalar.head) == (indexType == "full-text"))
      }
    }
  }

  test("centroid bitmap fields pre-filter top K and follow the vector definition") {
    withTable("T") {
      spark.sql("""CREATE TABLE T (id INT, v ARRAY<FLOAT>, tenant STRING, status STRING)
                  |TBLPROPERTIES (
                  |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
                  |'global-index.row-count-per-shard'='128',
                  |'vector-index.search-mode'='detail',
                  |'vector-index.post-filter.candidates-factor'='1')""".stripMargin)
      spark.sql("""INSERT INTO T SELECT cast(id AS INT),
                  |array(cast(IF(id < 32, id, id + 1000) AS FLOAT), 0.0f),
                  |IF(id % 2 = 0, 'red', 'blue'),
                  |CASE WHEN id = 48 THEN NULL ELSE 'busy' END FROM range(64)""".stripMargin)
      def build(extraFields: String = "", sharding: String = "centroid"): Unit = {
        val extra = if (extraFields.isEmpty) "" else s", extra_fields => '$extraFields'"
        spark
          .sql(
            s"""CALL sys.create_global_index(table=>'test.T',index_column=>'v',
               |index_type=>'ivf-flat', options=>'ivf-flat.sharding=$sharding,ivf-flat.dimension=2,
               |ivf-flat.metric=l2,ivf-flat.centroid.nlist=2,ivf-flat.nlist=1'$extra)""".stripMargin
              .replace("\n", ""))
          .collect()
      }
      def files: Seq[IndexFileMeta] = {
        val table = loadTable("T")
        table
          .store()
          .newIndexFileHandler()
          .scan(table.snapshotManager().latestSnapshot(), "ivf-flat")
          .asScala
          .map(_.indexFile())
          .toSeq
      }
      def nearest(predicate: String, probes: Int = 2): Seq[Int] =
        spark
          .sql(
            s"""SELECT id FROM vector_search('T','v',array(0.0f,0.0f),1,
               |map('centroid.nprobe','$probes','ivf.nprobe','1')) WHERE $predicate""".stripMargin)
          .collect()
          .map(_.getInt(0))
          .toSeq

      build()
      assert(nearest("status IS NULL").isEmpty)

      def assertBuildRejected(
          fields: String,
          message: String,
          sharding: String = "centroid"): Unit = {
        val previousFiles = files.map(_.fileName()).toSet
        val error = intercept[Exception](build(fields, sharding))
        assert(
          Iterator
            .iterate[Throwable](error)(_.getCause)
            .takeWhile(_ != null)
            .exists(e => Option(e.getMessage).exists(_.contains(message))))
        assert(files.map(_.fileName()).toSet == previousFiles)
      }
      assertBuildRejected("""{"status":"btree"}""", "Unsupported index type")
      assertBuildRejected("""{"status":"bitmap","status":"bitmap"}""", "Duplicate field")
      assertBuildRejected("""{"status":"bitmap"}""", "requires centroid sharding", "range")

      build("""{"tenant":"bitmap","status":"bitmap"}""")
      assert(files.count(CentroidIndexMeta.isRoutingModel) == 1)
      val table = loadTable("T")
      val paths = table.store().pathFactory().globalIndexFileFactory()
      val bitmaps = files.filter(CentroidIndexMeta.isScalarIndex).map {
        file => CentroidIndexMeta.file(file, paths).asInstanceOf[CentroidIndexFile]
      }
      assert(bitmaps.size == 2)
      assert(
        bitmaps.map(_.fieldId()).toSet ==
          Set(table.rowType().getField("tenant").id(), table.rowType().getField("status").id()))
      assert(bitmaps.forall(_.rowCount() == 64))
      val coveredPlan = table
        .newVectorSearchBuilder()
        .withVectorColumn("v")
        .withVector(Array(0f, 0f))
        .withLimit(1)
        .newVectorScan()
        .scan()
      assert(!coveredPlan.splits().asScala.exists(_.isInstanceOf[RawVectorSearchSplit]))
      assert(nearest("tenant IN ('red', 'green') AND status IS NULL") == Seq(48))
      assert(nearest("tenant = 'blue' AND status IS NULL").isEmpty)
      assert(nearest("status IS NULL", probes = 1).isEmpty)

      build("""{"status":"bitmap"}""")
      assert(files.count(CentroidIndexMeta.isRoutingModel) == 1)
      assert(files.count(CentroidIndexMeta.isScalarIndex) == 1)
      assert(files.forall(_.globalIndexMeta().extraFieldIds().length == 1))
      assert(nearest("status IS NULL") == Seq(48))
      for (inReader <- Seq(false, true)) {
        spark.sql(
          s"ALTER TABLE T SET TBLPROPERTIES ('global-index.query-in-reader.enabled'='$inReader')")
        assert(
          spark.sql("SELECT id FROM T WHERE status IS NULL").collect().map(_.getInt(0)).toSeq ==
            Seq(48))
      }

      intercept[Exception] {
        spark.sql("UPDATE T SET status = 'ready' WHERE id = 48").collect()
      }
      assert(nearest("status IS NULL") == Seq(48))
      spark.sql("ALTER TABLE T SET TBLPROPERTIES ('global-index.column-update-action'='IGNORE')")
      intercept[Exception] {
        spark.sql("UPDATE T SET status = 'ready' WHERE id = 48").collect()
      }
      spark.sql(
        "ALTER TABLE T SET TBLPROPERTIES ('global-index.column-update-action'='DROP_PARTITION_INDEX')")
      spark.sql("UPDATE T SET status = 'ready' WHERE id = 48").collect()
      assert(files.isEmpty)

      build("""{"status":"bitmap"}""")
      assert(nearest("status = 'ready'") == Seq(48))
      val centroidFiles = files.map(_.fileName()).toSet
      spark.sql("INSERT INTO T VALUES (64, array(2000.0f, 0.0f), 'red', 'new')").collect()
      build(sharding = "range")
      assert(centroidFiles.subsetOf(files.map(_.fileName()).toSet))
      assert(files.size == centroidFiles.size + 1)
      assert(nearest("status = 'ready'") == Seq(48))
      spark
        .sql("""CALL sys.drop_global_index(table=>'test.T',index_column=>'v',
               |index_type=>'ivf-flat')""".stripMargin)
        .collect()
      assert(files.isEmpty)
    }
  }

  test("centroid full-text fields filter vector candidates before ranking") {
    withTable("T") {
      runSql(
        """CREATE TABLE T (id INT, v ARRAY<FLOAT>, content STRING, tenant INT, note STRING, p INT)
          |PARTITIONED BY (p) TBLPROPERTIES (
          |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
          |'global-index.column-update-action'='THROW_ERROR', 'vector-index.search-mode'='fast',
          |'vector-index.post-filter.candidates-factor'='1')""".stripMargin)
      runSql("""INSERT INTO T VALUES
               |(0, array(0.0f, 0.0f), NULL, 9, 'near', 1),
               |(1, array(1.0f, 0.0f), 'orchard lime', 0, 'near', 1),
               |(2, array(5.0f, 0.0f), 'orchard apple', 0, 'target', 1),
               |(3, array(4.0f, 0.0f), 'apple orchard', 1, 'other', 1)""".stripMargin)
      runSql("INSERT INTO T VALUES (4, array(12.0f, 0.0f), 'orchard apple', 0, 'target', 0)")
      def build(partition: Int, extraFields: String): Unit = {
        runSql(
          s"""CALL sys.create_global_index(table=>'test.T', index_column=>'v', index_type=>'ivf-flat',
             |partitions=>'p=$partition', extra_fields=>'$extraFields',
             |options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=2,ivf-flat.nlist=1')""".stripMargin)
      }
      build(1, """{"tenant":"bitmap"}""")
      build(0, """{"content":"full-text","tenant":"bitmap"}""")

      val table = loadTable("T")
      val predicates = new PredicateBuilder(table.rowType())
      val content = table.rowType().getFieldIndex("content")
      val tenant = table.rowType().getFieldIndex("tenant")
      val note = table.rowType().getFieldIndex("note")
      val contentId = Int.box(table.rowType().getField("content").id())
      val noteId = Int.box(table.rowType().getField("note").id())
      val all = predicates.matchAll(content, "orchard apple")
      def files(partition: Int): Seq[IndexFileMeta] = table
        .store()
        .newIndexFileHandler()
        .scan(table.snapshotManager().latestSnapshot(), "ivf-flat")
        .asScala
        .filter(_.partition().getInt(0) == partition)
        .map(_.indexFile())
        .toSeq
      def routerFile(partition: Int): IndexFileMeta = files(partition)
        .find(CentroidIndexMeta.isRoutingModel)
        .get
      def routerMeta(partition: Int): Seq[Byte] =
        routerFile(partition).globalIndexMeta().indexMeta().toSeq
      def indexTypes(partition: Int): Map[Integer, String] =
        CentroidIndexMeta
          .extraFieldIndexTypes(files(partition).asJava)
          .asScala
          .toMap
      def append(): Unit = {
        runSql(
          """CALL sys.add_global_index_shards(table=>'test.T', index_column=>'v', index_type=>'ivf-flat',
            |partitions=>'p=0', options=>'ivf-flat.dimension=2,ivf-flat.centroid.nlist=2,ivf-flat.nlist=1')""".stripMargin)
      }
      def nearest(filter: Predicate): Set[Int] = {
        val matches = loadTable("T")
          .newVectorSearchBuilder()
          .withVectorColumn("v")
          .withVector(Array(0f, 0f))
          .withLimit(1)
          .withOption("centroid.nprobe", "2")
          .withOption("ivf.nprobe", "1")
          .withFilter(filter)
          .executeLocal()
          .results()
        runSql("SELECT id, _ROW_ID FROM T")
          .filter(row => matches.contains(row.getLong(1)))
          .map(_.getInt(0))
          .toSet
      }

      val originalRouter = routerMeta(1)
      val header = "PAIMCENT".getBytes(StandardCharsets.US_ASCII).toSeq ++ Seq(1.toByte, 'R'.toByte)
      val metric = "l2".getBytes(StandardCharsets.UTF_8).toSeq
      assert(originalRouter.take(10) == header && originalRouter.drop(30) == metric)
      val textRouter = routerMeta(0)
      assert(textRouter.take(10) == header && textRouter.drop(30) == metric)
      assert(indexTypes(0) == Map(contentId -> "full-text"))
      assert(indexTypes(1).isEmpty)
      val bitmapGeneration = files(1).map(_.fileName()).toSet

      val addFields =
        """CALL sys.add_global_index_fields(table=>'test.T', index_column=>'v', index_type=>'ivf-flat',
          |extra_fields=>'{"content":"full-text","note":"full-text"}')""".stripMargin
      assert(runSql(addFields).head.getBoolean(0))
      assert(indexTypes(0) == Map(contentId -> "full-text", noteId -> "full-text"))
      assert(indexTypes(1) == indexTypes(0))
      assert(routerMeta(1) == originalRouter)
      assert(routerMeta(0) == textRouter)
      assert(bitmapGeneration.subsetOf(files(1).map(_.fileName()).toSet))
      assert(nearest(predicates.matchAny(content, "plum lime")) == Set(1))
      assert(nearest(all) == Set(3))
      assert(nearest(PredicateBuilder.and(all, predicates.equal(tenant, Int.box(0)))) == Set(2))
      assert(nearest(PredicateBuilder.or(all, predicates.equal(tenant, Int.box(9)))) == Set(0))
      assert(nearest(predicates.matchAll(content, "missing")).isEmpty)
      assert(nearest(predicates.matchAny(note, "target")) == Set(2))
      val sql =
        """SELECT id FROM vector_search('T','v',array(0.0f,0.0f),1,
          |map('centroid.nprobe','2','ivf.nprobe','1'))
          |WHERE MATCH_ALL(content, 'orchard apple') AND MATCH_ANY(note, 'target')""".stripMargin
      assert(runSql(sql) == Seq(Row(2)))

      val originalFiles = files(0).map(_.fileName()).toSet
      runSql("INSERT INTO T VALUES (5, NULL, 'orchard apple', 0, 'new', 0)")
      append()
      assert(routerMeta(0) == textRouter)
      assert(files(0).map(_.fileName()).toSet == originalFiles)
      assert(files(0).forall(_.globalIndexMeta().rowRangeEnd() == 5L))
      assert(nearest(all) == Set(3))

      runSql("INSERT INTO T VALUES (6, array(0.5f, 0.0f), 'orchard apple', 0, 'avocado', 0)")
      append()
      assert(nearest(all) == Set(6))
      assert(routerMeta(0).drop(30) == metric)
      assert((files(0) ++ files(1)).forall(_.globalIndexMeta().sourceMeta().length == 24))
      assert(nearest(predicates.matchAny(note, "avocado")) == Set(6))
      assert(nearest(PredicateBuilder.and(all, predicates.equal(tenant, Int.box(1)))) == Set(3))
      runSql(
        """CALL sys.drop_global_index_fields(table=>'test.T', index_column=>'v', index_type=>'ivf-flat',
          |extra_fields=>'{"note":"full-text"}')""".stripMargin)
      assert(indexTypes(0) == Map(contentId -> "full-text"))
      assert(indexTypes(1) == indexTypes(0))
      assert(nearest(all) == Set(6))

      // A gap starts a new range, even when the previous routing model can be reused.
      runSql("INSERT INTO T VALUES (7, NULL, NULL, 0, NULL, 1)")
      runSql("INSERT INTO T VALUES (8, NULL, NULL, 0, NULL, 0)")
      val before = files(0).toSet
      assertMissingVectors(append())
      assert(files(0).toSet == before)
      runSql("INSERT INTO T VALUES (9, array(0.1f, 0.0f), 'orchard apple', 0, NULL, 0)")
      append()
      val lastRange = files(0).filter(_.globalIndexMeta().rowRangeStart() == 8L)
      val router = lastRange.find(CentroidIndexMeta.isRoutingModel).get
      assert(router.globalIndexMeta().indexMeta().drop(30).toSeq == metric)
      assert(lastRange.count(CentroidIndexMeta.isFullTextIndex) == 1)
      assert(nearest(all) == Set(9))
    }
  }

  test("centroid full-text uses the column analyzer across batches without a Bitmap") {
    withTable("T") {
      runSql("""CREATE TABLE T (id INT, v ARRAY<FLOAT>, content STRING) TBLPROPERTIES (
               |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
               |'fields.content.index-options'='{"tokenizer":"raw"}',
               |'vector-index.post-filter.candidates-factor'='1')""".stripMargin)
      runSql("INSERT INTO T VALUES (0, array(0.0f, 0.0f), NULL)")
      runSql(
        """CALL sys.create_global_index(table=>'test.T', index_column=>'v', index_type=>'ivf-flat',
          |extra_fields=>'{"content":"full-text"}',
          |options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=1,ivf-flat.nlist=1')""".stripMargin)
      val sql =
        """SELECT id FROM vector_search('T','v',array(0.0f,0.0f),1)
          |WHERE MATCH_ANY(content, 'lake')""".stripMargin
      assert(runSql(sql).isEmpty)
      runSql("""INSERT INTO T VALUES (1, array(1.0f, 0.0f), 'lake storage'),
               |(2, array(2.0f, 0.0f), 'lake')""".stripMargin)
      runSql(
        """CALL sys.add_global_index_shards(table=>'test.T', index_column=>'v', index_type=>'ivf-flat',
          |options=>'ivf-flat.nlist=1')""".stripMargin)
      assert(runSql(sql) == Seq(Row(2)))

      val table = loadTable("T")
      val predicates = new PredicateBuilder(table.rowType())
      val content = table.rowType().getFieldIndex("content")
      def rangeMatches(filter: Predicate): Long = table
        .newVectorSearchBuilder()
        .withVectorColumn("v")
        .withLimit(3)
        .withFilter(filter)
        .newVectorRangeRead(VectorDistanceRange.atMost(4))
        .searchTopK(Array(Array(0f, 0f)))
        .results()
        .get(0)
        .results()
        .getLongCardinality

      val options = TextMatch.options(table.coreOptions(), "content")
      assert(rangeMatches(predicates.textMatch(content, "lake", false, options)) == 1)
      // The default analyzer also matches "lake storage" and must bypass the raw index.
      assert(rangeMatches(predicates.matchAny(content, "lake")) == 2)
    }
  }

  test("add_global_index_fields reuses a full-text-only centroid index across batches") {
    withTable("T") {
      runSql(
        """CREATE TABLE T (id INT, v ARRAY<FLOAT>, content STRING, tag STRING, tenant INT, p INT)
          |PARTITIONED BY (p) TBLPROPERTIES (
          |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
          |'vector-index.post-filter.candidates-factor'='1')""".stripMargin)
      runSql("""INSERT INTO T VALUES (0, array(0.0f, 0.0f), NULL, 'near', 0, 0),
               |(1, NULL, 'absent', 'target', 1, 0),
               |(2, array(9.0f, 0.0f), NULL, 'target', 1, 0)""".stripMargin)
      def build(p: Int, fields: String): Unit = {
        runSql(
          s"""CALL sys.create_global_index(table=>'test.T', index_column=>'v', index_type=>'ivf-flat',
             |partitions=>'p=$p', extra_fields=>'$fields',
             |options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=2,ivf-flat.nlist=1')""".stripMargin)
      }
      build(0, """{"content":"full-text"}""")
      runSql("""INSERT INTO T VALUES (3, array(8.0f, 0.0f), 'lake', 'target', 2, 0),
               |(4, array(1.0f, 0.0f), 'lake', NULL, NULL, 0)""".stripMargin)
      runSql(
        """CALL sys.add_global_index_shards(table=>'test.T', index_column=>'v', index_type=>'ivf-flat',
          |options=>'ivf-flat.nlist=1')""".stripMargin)
      runSql("INSERT INTO T VALUES (5, array(2.0f, 0.0f), 'lake', 'other', 3, 1)")
      build(1, """{"id":"bitmap"}""")

      val table = loadTable("T")
      def files = table
        .store()
        .newIndexFileHandler()
        .scan(table.snapshotManager().latestSnapshot(), "ivf-flat")
        .asScala
        .map(_.indexFile().fileName())
        .toSet
      val original = files
      val add =
        """CALL sys.add_global_index_fields(table=>'test.T', index_column=>'v', index_type=>'ivf-flat',
          |extra_fields=>'{"tenant":"bitmap","tag":"full-text"}')""".stripMargin
      assert(runSql(add).head.getBoolean(0))
      val extended = files
      assert(original.subsetOf(extended))
      assert(extended.size == original.size + 6)
      assert(runSql(add).head.getBoolean(0))
      assert(files == extended)
      def nearest(filter: String): Seq[Row] =
        runSql(s"""SELECT id FROM vector_search('T','v',array(0.0f,0.0f),1,
                  |map('centroid.nprobe','2','ivf.nprobe','1')) WHERE $filter""".stripMargin)
      assert(nearest("tenant = 1 AND MATCH_ANY(tag, 'target')") == Seq(Row(2)))
      assert(nearest("p = 0 AND MATCH_ALL(content, 'lake') AND tenant = 2") == Seq(Row(3)))
      assert(nearest("tenant IS NULL") == Seq(Row(4)))
      assert(nearest("tenant = 3 AND MATCH_ALL(tag, 'other')") == Seq(Row(5)))
    }
  }

  test("add_global_index_shards extends one coverage range without rewriting existing files") {
    withTable("T") {
      runSql("""CREATE TABLE T (id INT, v ARRAY<FLOAT>, tag STRING, p INT)
               |PARTITIONED BY (p) TBLPROPERTIES (
               |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
               |'deletion-vectors.enabled'='true', 'vector-index.search-mode'='fast',
               |'vector-index.post-filter.candidates-factor'='1')""".stripMargin)
      runSql("INSERT INTO T VALUES (0, array(0.0f, 0.0f), 'other', 0)")
      runSql("""INSERT INTO T VALUES (1, array(0.0f, 0.0f), 'near', 1),
               |(2, array(100.0f, 0.0f), 'old', 1), (3, NULL, 'old', 1)""".stripMargin)
      runSql(
        """CALL sys.create_global_index(table=>'test.T',index_column=>'v',
          |index_type=>'ivf-flat',partitions=>'p=1',extra_fields=>'{"tag":"bitmap"}',
          |options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=2,ivf-flat.nlist=1')""".stripMargin)

      def append(): Unit = {
        assert(runSql("""CALL sys.add_global_index_shards(table=>'test.T',index_column=>'v',
                        |index_type=>'ivf-flat',partitions=>'p=1',
                        |options=>'ivf-flat.nlist=1')""".stripMargin).head.getBoolean(0))
      }

      val table = loadTable("T")
      val paths = table.store().pathFactory().globalIndexFileFactory()
      def files: Seq[IndexFileMeta] = table
        .store()
        .newIndexFileHandler()
        .scan(table.snapshotManager().latestSnapshot(), "ivf-flat")
        .asScala
        .map(_.indexFile())
        .toSeq

      val original = files
      runSql("INSERT INTO T VALUES (4, array(101.0f, 0.0f), 'new', 1)")
      val staged = CentroidGlobalIndexTopoBuilder.appendShards(
        spark,
        table,
        "ivf-flat",
        table.rowType().getField("v"),
        SparkProcedureUtils.convertPartitionsToPartitionPredicate("p=1", table, spark),
        new Options(table.options())
      )
      append()
      val published = files.toSet
      val stale = table.newCommit("stale-centroid-shards")
      try {
        intercept[Exception](stale.commit(staged))
      } finally {
        stale.close()
      }
      assert(files.toSet == published)
      runSql("INSERT INTO T VALUES (5, NULL, 'new', 1)")
      append()
      val extended = files
      assert(
        extended.map(_.globalIndexMeta().rowRange()).distinct.map(r => (r.from, r.to)) ==
          Seq(1L -> 5L))
      assert(extended.count(CentroidIndexMeta.isRoutingModel) == 1)
      assert(original.forall(
        f =>
          extended.exists(g => paths.toPath(f) == paths.toPath(g) && f.fileSize() == g.fileSize())))
      val newFiles = extended.filterNot(f => original.exists(_.fileName() == f.fileName()))
      assert(newFiles.size == 2)
      assert(newFiles.count(CentroidIndexMeta.isScalarIndex) == 1)
      assert(
        newFiles.forall(
          f =>
            CentroidIndexMeta
              .file(f, paths)
              .asInstanceOf[CentroidIndexFile]
              .rowIdOffset() == 3L))

      def nearest(where: String): Seq[Int] = runSql(
        s"""SELECT id FROM vector_search('T','v',array(101.0f,0.0f),1,
           |map('centroid.nprobe','2','ivf.nprobe','1')) WHERE p = 1 AND $where""".stripMargin)
        .map(_.getInt(0))
      assert(nearest("tag = 'old'") == Seq(2))
      assert(nearest("tag = 'new'") == Seq(4))
      val snapshot = table.snapshotManager().latestSnapshotId()
      append()
      assert(table.snapshotManager().latestSnapshotId() == snapshot)

      runSql("ALTER TABLE T ADD COLUMNS (tier INT)")
      runSql("UPDATE T SET tier = 9 WHERE p = 1 AND id = 4")
      runSql(
        """CALL sys.add_global_index_fields(table=>'test.T',index_column=>'v',
          |index_type=>'ivf-flat',partitions=>'p=1',extra_fields=>'{"tier":"bitmap"}')""".stripMargin)
      assert(nearest("tag = 'new' AND tier = 9") == Seq(4))
      assert(nearest("tag = 'old' AND tier IS NULL") == Seq(2))
      runSql("DELETE FROM T WHERE p = 1 AND id = 4")
      assert(nearest("tag = 'new'").isEmpty)
      assert(nearest("tag = 'old'") == Seq(2))

      runSql("INSERT INTO T (id, v, tag, p, tier) VALUES (6, array(105.0f, 0.0f), 'other', 0, 9)")
      runSql("INSERT INTO T (id, v, tag, p, tier) VALUES (7, NULL, 'separate', 1, 9)")
      val beforeGap = files.toSet
      assertMissingVectors(append())
      assert(files.toSet == beforeGap)
      assert(nearest("tag = 'old'") == Seq(2))

      runSql(
        "INSERT INTO T (id, v, tag, p, tier) VALUES (8, array(105.0f, 0.0f), 'separate', 1, 9)")
      append()
      val ranges = files.map(_.globalIndexMeta().rowRange()).map(r => r.from -> r.to).toSet
      assert(ranges == Set(1L -> 5L, 7L -> 8L))
      assert(files.count(CentroidIndexMeta.isRoutingModel) == 2)
      assert(nearest("tag = 'separate' AND tier = 9") == Seq(8))
    }
  }

  test("add_global_index_shards preserves the scan snapshot of reused files for range refresh") {
    withTable("T") {
      runSql("""CREATE TABLE T (id INT, v ARRAY<FLOAT>) TBLPROPERTIES (
               |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
               |'global-index.column-update-action'='IGNORE', 'ivf-flat.dimension'='2',
               |'ivf-flat.metric'='l2', 'vector-index.search-mode'='fast')""".stripMargin)
      runSql("INSERT INTO T VALUES (1, array(10.0f, 0.0f)), (2, array(100.0f, 0.0f))")
      def build(sharding: String): Unit = {
        runSql(
          s"""CALL sys.create_global_index(table=>'test.T',index_column=>'v',
             |index_type=>'ivf-flat',options=>'ivf-flat.sharding=$sharding,ivf-flat.nlist=1')""".stripMargin)
      }
      def append(): Unit = {
        runSql(
          "CALL sys.add_global_index_shards(table=>'test.T',index_column=>'v',index_type=>'ivf-flat')")
      }

      build("centroid")
      val table = loadTable("T")
      def files: Seq[IndexFileMeta] = table
        .store()
        .newIndexFileHandler()
        .scan(table.snapshotManager().latestSnapshot(), "ivf-flat")
        .asScala
        .map(_.indexFile())
        .toSeq
      def nearest: Seq[Row] =
        runSql("SELECT id FROM vector_search('T','v',array(0.0f,0.0f),1)")

      val original = files.map(f => f.fileName() -> f.globalIndexMeta().sourceMeta().toSeq).toMap
      runSql("INSERT INTO T VALUES (3, array(200.0f, 0.0f))")
      append()
      val fresh = table.snapshotManager().latestSnapshotId()
      build("range")
      assert(table.snapshotManager().latestSnapshotId() == fresh)

      runSql("UPDATE T SET v = array(0.0f, 0.0f) WHERE id = 2")
      runSql("INSERT INTO T VALUES (4, array(300.0f, 0.0f))")
      val before = files.toSet
      val retained = before.map(f => f.fileName() -> f.globalIndexMeta().sourceMeta().toSeq).toMap
      assert(original.forall { case (name, source) => retained.get(name).contains(source) })
      val staged = CentroidGlobalIndexTopoBuilder.appendShards(
        spark,
        table,
        "ivf-flat",
        table.rowType().getField("v"),
        null,
        new Options(table.options())
      )
      runSql("UPDATE T SET v = array(400.0f, 0.0f) WHERE id = 4")
      val stale = table.newCommit("stale-centroid-source")
      try {
        val failure = intercept[Exception](stale.commit(staged))
        assert(
          Iterator
            .iterate[Throwable](failure)(_.getCause)
            .takeWhile(_ != null)
            .exists(
              e => Option(e.getMessage).exists(_.contains("Centroid index source rows changed"))))
      } finally {
        stale.close()
      }
      assert(files.toSet == before)

      val scanSnapshot = table.snapshotManager().latestSnapshot().id()
      append()
      val extended = files
      assert(extended.count(f => retained.contains(f.fileName())) == retained.size)
      extended.foreach {
        file =>
          retained.get(file.fileName()) match {
            case Some(source) => assert(file.globalIndexMeta().sourceMeta().toSeq == source)
            case None =>
              assert(
                DataEvolutionIndexSourceMeta.fromIndexFile(file).scanSnapshotId() == scanSnapshot)
          }
      }
      assert(nearest == Seq(Row(1)))
      build("range")
      assert(nearest == Seq(Row(2)))
      assert(files.forall(f => !CentroidIndexMeta.isWrapped(f.globalIndexMeta().indexMeta())))
    }
  }

  test("add_global_index_shards trains a router when an all-null index gets its first vectors") {
    withTable("T") {
      runSql("""CREATE TABLE T (id INT, v ARRAY<FLOAT>) TBLPROPERTIES (
               |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
               |'global-index.column-update-action'='IGNORE', 'vector-index.search-mode'='fast',
               |'ivf-flat.dimension'='2',
               |'ivf-flat.metric'='l2')""".stripMargin)
      runSql("INSERT INTO T VALUES (1, NULL)")
      runSql("""CALL sys.create_global_index(table=>'test.T',index_column=>'v',
               |index_type=>'ivf-flat',options=>'ivf-flat.sharding=centroid')""".stripMargin)
      val table = loadTable("T")
      def files: Seq[IndexFileMeta] = table
        .store()
        .newIndexFileHandler()
        .scan(table.snapshotManager().latestSnapshot(), "ivf-flat")
        .asScala
        .map(_.indexFile())
        .toSeq
      assert(files.size == 1 && CentroidIndexMeta.isEmptyRouter(files.head))

      runSql("UPDATE T SET v = array(0.0f, 0.0f) WHERE id = 1")
      runSql("INSERT INTO T VALUES (2, array(1.0f, 0.0f))")
      runSql(
        "CALL sys.add_global_index_shards(table=>'test.T',index_column=>'v',index_type=>'ivf-flat')")
      assert(files.size == 2 && files.count(CentroidIndexMeta.isRoutingModel) == 1)
      assert(
        files.forall(
          f =>
            f.globalIndexMeta().rowRangeStart() == 0L &&
              f.globalIndexMeta().rowRangeEnd() == 1L))
      assert(runSql("SELECT id FROM vector_search('T','v',array(1.0f,0.0f),1)") == Seq(Row(2)))
      runSql("""CALL sys.create_global_index(table=>'test.T',index_column=>'v',
               |index_type=>'ivf-flat',options=>'ivf-flat.sharding=range')""".stripMargin)
      assert(runSql("SELECT id FROM vector_search('T','v',array(0.0f,0.0f),1)") == Seq(Row(1)))
    }
  }

  test("add_global_index_fields extends centroid Bitmaps in the selected partition") {
    withTable("T") {
      spark.sql("""CREATE TABLE T (id INT, v ARRAY<FLOAT>, tenant STRING, priority INT, p INT)
                  |PARTITIONED BY (p) TBLPROPERTIES (
                  |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
                  |'deletion-vectors.enabled'='true', 'vector-index.search-mode'='fast',
                  |'vector-index.post-filter.candidates-factor'='1')""".stripMargin)
      spark.sql("INSERT INTO T VALUES (1, array(0.0f, 0.0f), 'bulk', 0, 0)")
      spark.sql("""INSERT INTO T VALUES
                  |(10, array(0.0f, 0.0f), 'bulk', 0, 1),
                  |(11, array(101.0f, 0.0f), 'legacy', 7, 1),
                  |(12, array(20.0f, 0.0f), NULL, 0, 1),
                  |(13, NULL, 'legacy', 7, 1),
                  |(14, array(1.0f, 0.0f), 'bulk', 0, 1),
                  |(15, array(200.0f, 0.0f), 'bulk', 0, 1)""".stripMargin)
      spark.sql("INSERT INTO T VALUES (2, array(1.0f, 0.0f), 'bulk', 0, 0)")
      spark.sql("INSERT INTO T VALUES (16, array(500.0f, 0.0f), 'legacy', 7, 1)")
      runSql(
        """CALL sys.create_global_index(table=>'test.T', index_column=>'v',
          |index_type=>'ivf-flat', extra_fields=>'{"tenant":"bitmap","priority":"bitmap"}',
          |options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=2,ivf-flat.nlist=1,ivf-flat.train.sample-ratio=1')""".stripMargin)
      spark.sql("ALTER TABLE T ADD COLUMNS (region STRING, tier INT)")
      spark.sql("UPDATE T SET region = 'apac' WHERE id IN (12, 13, 14)").collect()
      spark.sql("DELETE FROM T WHERE id = 14").collect()

      def filesByPartition: Map[Int, Set[IndexFileMeta]] = {
        val table = loadTable("T")
        table
          .store()
          .newIndexFileHandler()
          .scan(table.snapshotManager().latestSnapshot(), "ivf-flat")
          .asScala
          .groupBy(_.partition().getInt(0))
          .map { case (partition, entries) => partition -> entries.map(_.indexFile()).toSet }
          .toMap
      }

      def addFields(): Unit = {
        assert(
          runSql("""CALL sys.add_global_index_fields(table=>'test.T', index_column=>'v',
                   |index_type=>'ivf-flat', extra_fields=>'{"region":"bitmap","tier":"bitmap","tenant":"bitmap"}',
                   |partitions=>'p=1')""".stripMargin).head.getBoolean(0))
      }

      val table = loadTable("T")
      val beforeSnapshot = table.snapshotManager().latestSnapshot()
      val before = filesByPartition
      addFields()
      val after = filesByPartition
      assert(after(0) == before(0))
      val paths = table.store().pathFactory().globalIndexFileFactory()
      val beforeFiles = before(1).map(f => (paths.toPath(f), f.fileSize()))
      val afterFiles = after(1).map(f => (paths.toPath(f), f.fileSize()))
      assert(beforeFiles.subsetOf(afterFiles))
      assert(before(1).count(CentroidIndexMeta.isScalarIndex) == 4)
      val fields = Seq("tenant", "priority", "region", "tier").map(table.rowType().getField(_).id())
      val newFiles = after(1).filterNot(f => beforeFiles.contains((paths.toPath(f), f.fileSize())))
      assert(newFiles.size == 4)
      assert(newFiles.forall(CentroidIndexMeta.isScalarIndex))
      val newFieldIds = newFiles.map(
        f => CentroidIndexMeta.file(f, paths).asInstanceOf[CentroidIndexFile].fieldId())
      assert(newFieldIds == fields.drop(2).toSet)
      assert(after(1).forall(_.globalIndexMeta().extraFieldIds().toSeq == fields))

      val combinedFilter = "(region = 'apac' OR (tenant = 'legacy' AND priority = 7))"
      val query =
        s"""SELECT id FROM vector_search('T','v',array(0.0f,0.0f),1,
           |map('centroid.nprobe','2','ivf.nprobe','1'))
           |WHERE p = 1 AND $combinedFilter""".stripMargin
      assert(runSql(query).map(_.getInt(0)) == Seq(12))
      assert(
        runSql(query.replace(combinedFilter, "tenant = 'legacy' AND priority = 7"))
          .map(_.getInt(0)) == Seq(11))
      assert(
        runSql(query.replace(combinedFilter, "region = 'apac' AND tier IS NULL"))
          .map(_.getInt(0)) == Seq(12))

      sys.env.get("PAIMON_JAVA_CENTROID_FIXTURE").foreach {
        directory =>
          FileUtils.copyDirectory(
            new File(tempDBDir, s"$dbName0.db/T"),
            new File(directory, s"$dbName0.db/centroid_appended_bitmap"))
      }

      val historical = table
        .newVectorSearchBuilder()
        .asInstanceOf[VectorSearchBuilderImpl]
        .withSnapshot(beforeSnapshot)
        .withVectorColumn("v")
        .withVector(Array(0.0f, 0.0f))
        .withOption("centroid.nprobe", "2")
        .withLimit(1)
        .withFilter(new PredicateBuilder(table.rowType())
          .isNull(table.rowType().getFieldIndex("tenant")))
      assert(
        historical
          .newVectorRead()
          .read(historical.newVectorScan().scan())
          .results()
          .getLongCardinality() == 1)

      val addedSnapshot = table.snapshotManager().latestSnapshotId()
      addFields()
      assert(table.snapshotManager().latestSnapshotId() == addedSnapshot)
      assert(filesByPartition == after)
      intercept[Exception] {
        runSql("UPDATE T SET region = 'eu' WHERE id = 12")
      }
      assert(runSql(query).map(_.getInt(0)) == Seq(12))
      runSql("ALTER TABLE T SET TBLPROPERTIES ('global-index.column-update-action'='IGNORE')")
      addFields()
      assert(table.snapshotManager().latestSnapshotId() == addedSnapshot)
      assert(filesByPartition == after)
    }
  }

  test("drop_global_index_fields removes only the selected centroid Bitmaps") {
    withTable("T") {
      runSql(
        """CREATE TABLE T (id INT, v ARRAY<FLOAT>, tenant STRING, region STRING, p INT)
          |PARTITIONED BY (p) TBLPROPERTIES (
          |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
          |'write-only'='true', 'vector-index.post-filter.candidates-factor'='1')""".stripMargin)
      runSql("""INSERT INTO T VALUES
               |(10, array(0.0f, 0.0f), 'bulk', 'us', 1),
               |(11, array(10.0f, 0.0f), 'rare', 'apac', 1)""".stripMargin)
      runSql("INSERT INTO T VALUES (1, array(0.0f, 0.0f), 'rare', 'apac', 0)")
      runSql("INSERT INTO T VALUES (12, array(20.0f, 0.0f), 'bulk', 'us', 1)")
      runSql(
        """CALL sys.create_global_index(table=>'test.T', index_column=>'v',
          |index_type=>'ivf-flat', extra_fields=>'{"tenant":"bitmap","region":"bitmap"}',
          |options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=1,ivf-flat.nlist=1')""".stripMargin)
      runSql("ALTER TABLE T ADD COLUMNS (note STRING)")
      runSql("INSERT INTO T VALUES (2, NULL, 'rare', 'apac', 0, NULL)")
      runSql("CALL sys.expire_snapshots(table=>'test.T', retain_min=>1, retain_max=>1)")

      val table = loadTable("T")
      val snapshots = table.snapshotManager()
      val handler = table.store().newIndexFileHandler()
      val paths = table.store().pathFactory().globalIndexFileFactory()
      val tenantId = table.rowType().getField("tenant").id()
      val regionId = table.rowType().getField("region").id()
      def filesByPartition(snapshot: Snapshot): Map[Int, Set[IndexFileMeta]] =
        handler.scan(snapshot, "ivf-flat").asScala.groupBy(_.partition().getInt(0)).map {
          case (partition, entries) => partition -> entries.map(_.indexFile()).toSet
        }

      def dryRunDrop(column: String): Long =
        runSql(s"""CALL sys.drop_global_index(table=>'test.T', index_column=>'$column',
                  |index_type=>'ivf-flat', partitions=>'p=1', dry_run=>true)""".stripMargin).head
          .getLong(1)

      def nearest(predicate: String): Seq[Int] =
        runSql(s"""SELECT id FROM vector_search('T','v',array(0.0f,0.0f),1,
                  |map('centroid.nprobe','1','ivf.nprobe','1'))
                  |WHERE p = 1 AND $predicate""".stripMargin).map(_.getInt(0))

      val beforeSnapshot = snapshots.latestSnapshot()
      val before = filesByPartition(beforeSnapshot)
      val removed = before(1).filter {
        file =>
          CentroidIndexMeta.isScalarIndex(file) &&
          CentroidIndexMeta.file(file, paths).asInstanceOf[CentroidIndexFile].fieldId() == regionId
      }
      assert(removed.size == 2)
      assert(before(1).count(CentroidIndexMeta.isRoutingModel) == 2)
      val originalSource = DataEvolutionIndexSourceMeta.fromIndexFile(removed.head)
      assert(!snapshots.snapshotExists(originalSource.scanSnapshotId() + 1))
      assert(originalSource.sourceSchemaId() != table.schema().id())
      assert(dryRunDrop("v") == before(1).size)
      assert(dryRunDrop("region") == 0)
      assert(nearest("region = 'apac'") == Seq(11))

      val drop =
        """CALL sys.drop_global_index_fields(table=>'test.T', index_column=>'v',
          |index_type=>'ivf-flat', extra_fields=>'{"region":"bitmap"}', partitions=>'p=1')""".stripMargin
      assert(runSql(drop).head.getBoolean(0))
      val afterSnapshot = snapshots.latestSnapshot()
      val after = filesByPartition(afterSnapshot)
      assert(afterSnapshot.id() == beforeSnapshot.id() + 1)
      assert(after(0) == before(0))
      assert(after(1).map(paths.toPath) == (before(1) -- removed).map(paths.toPath))
      assert(after(1).forall(_.globalIndexMeta().extraFieldIds().toSeq == Seq(tenantId)))
      assert(after(1).count(CentroidIndexMeta.isRoutingModel) == 2)
      assert(after(1).forall {
        file =>
          val source = DataEvolutionIndexSourceMeta.fromIndexFile(file)
          source.scanSnapshotId() == beforeSnapshot.id() &&
          source.sourceSchemaId() == originalSource.sourceSchemaId()
      })
      assert(filesByPartition(beforeSnapshot) == before)
      assert(removed.forall(file => table.fileIO().exists(paths.toPath(file))))
      assert(nearest("region = 'apac'").isEmpty)
      assert(nearest("tenant = 'rare' AND region = 'apac'").isEmpty)
      assert(nearest("tenant = 'rare'") == Seq(11))
      assert(runSql(drop).head.getBoolean(0))
      assert(snapshots.latestSnapshot().id() == afterSnapshot.id())

      runSql("UPDATE T SET region = 'emea' WHERE p = 1 AND id = 11")
      assert(filesByPartition(snapshots.latestSnapshot()) == after)
      runSql(
        """CALL sys.add_global_index_fields(table=>'test.T', index_column=>'v',
          |index_type=>'ivf-flat', extra_fields=>'{"region":"bitmap"}', partitions=>'p=1')""".stripMargin)
      assert(nearest("region = 'emea'") == Seq(11))
    }
  }

  test("drop_global_index_fields rejects a last field or a stale generation") {
    withTable("T") {
      runSql(
        """CREATE TABLE T (v ARRAY<FLOAT>, tenant STRING, region STRING, tier INT, p INT)
          |PARTITIONED BY (p) TBLPROPERTIES (
          |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true')""".stripMargin)
      runSql("""INSERT INTO T VALUES
               |(array(0.0f, 0.0f), 'a', 'us', 1, 0),
               |(array(1.0f, 0.0f), 'b', 'us', 2, 1)""".stripMargin)
      def build(partition: Int, fields: String): Unit = {
        runSql(
          s"""CALL sys.create_global_index(table=>'test.T', index_column=>'v',
             |index_type=>'ivf-flat', partitions=>'p=$partition', extra_fields=>'$fields',
             |options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.centroid.nlist=1,ivf-flat.nlist=1')""".stripMargin)
      }
      build(0, """{"tenant":"bitmap","region":"bitmap"}""")
      build(1, """{"region":"bitmap"}""")

      val table = loadTable("T")
      val snapshots = table.snapshotManager()
      val handler = table.store().newIndexFileHandler()
      val before = snapshots.latestSnapshot()
      val drop = """CALL sys.drop_global_index_fields(table=>'test.T', index_column=>'v',
                   |index_type=>'ivf-flat', extra_fields=>'{"region":"bitmap"}'""".stripMargin
      val last = intercept[Exception](runSql(s"$drop)"))
      assert(Iterator.iterate[Throwable](last)(_.getCause).takeWhile(_ != null).exists {
        e => Option(e.getMessage).exists(_.contains("At least one scalar field must remain"))
      })
      assert(snapshots.latestSnapshot().id() == before.id())

      val partition = SparkProcedureUtils.convertPartitionsToPartitionPredicate("p=0", table, spark)
      val rowType = table.rowType()
      val stale = CentroidIndexFields.drop(
        table,
        "ivf-flat",
        rowType.getField("v"),
        Seq(rowType.getField("region")).asJava,
        partition)
      runSql(
        """CALL sys.add_global_index_fields(table=>'test.T', index_column=>'v',
          |index_type=>'ivf-flat', extra_fields=>'{"tier":"bitmap"}', partitions=>'p=0')""".stripMargin)
      val added = snapshots.latestSnapshot()
      val files = handler.scan(added, "ivf-flat").asScala.map(_.indexFile()).toSet
      val commit = table.newCommit("stale-bitmap-drop")
      try {
        val conflict = intercept[Exception](commit.commit(stale))
        assert(Iterator.iterate[Throwable](conflict)(_.getCause).takeWhile(_ != null).exists {
          e => Option(e.getMessage).exists(_.contains("metadata does not match the current entry"))
        })
      } finally {
        commit.close()
      }
      assert(snapshots.latestSnapshot().id() == added.id())
      val paths = table.store().pathFactory().globalIndexFileFactory()
      assert(files.forall(file => table.fileIO().exists(paths.toPath(file))))
      assert(runSql(s"$drop, partitions=>'p=0')").head.getBoolean(0))
      val remainingIds = Seq("tenant", "tier").map(rowType.getField(_).id())
      val remaining = handler
        .scan(snapshots.latestSnapshot(), "ivf-flat")
        .asScala
        .filter(_.partition().getInt(0) == 0)
      assert(remaining.nonEmpty)
      assert(
        remaining.forall(_.indexFile().globalIndexMeta().extraFieldIds().toSeq == remainingIds))
    }
  }

  test("drop_global_index_fields rejects a retained Bitmap for a dropped column") {
    withTable("T") {
      runSql(
        """CREATE TABLE T (v ARRAY<FLOAT>, tenant STRING, region STRING) TBLPROPERTIES (
          |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true')""".stripMargin)
      runSql("INSERT INTO T VALUES (array(0.0f, 0.0f), 'tenant', 'us')")
      runSql(
        """CALL sys.create_global_index(table=>'test.T', index_column=>'v', index_type=>'ivf-flat',
          |extra_fields=>'{"tenant":"bitmap","region":"bitmap"}',
          |options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.centroid.nlist=1')""".stripMargin)
      val tenantId = loadTable("T").rowType().getField("tenant").id()
      runSql("ALTER TABLE T DROP COLUMN tenant")

      val table = loadTable("T")
      assert(!table.rowType().containsField(tenantId))
      val snapshots = table.snapshotManager()
      val before = snapshots.latestSnapshot().id()
      val failure = intercept[Exception] {
        runSql("""CALL sys.drop_global_index_fields(table=>'test.T', index_column=>'v',
                 |index_type=>'ivf-flat', extra_fields=>'{"region":"bitmap"}')""".stripMargin)
      }
      val message =
        s"Retained scalar field ID $tenantId is missing from the table schema. Rebuild the centroid index."
      assert(Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).exists {
        e => Option(e.getMessage).contains(message)
      })
      assert(snapshots.latestSnapshot().id() == before)
    }
  }

  test("add_global_index_fields rejects an existing Bitmap whose field type changed") {
    withTable("T") {
      spark.sql(
        """CREATE TABLE T (v ARRAY<FLOAT>, flag INT, tag STRING) TBLPROPERTIES (
          |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true')""".stripMargin)
      spark.sql("INSERT INTO T VALUES (array(0.0f, 0.0f), 7, 'active')")
      runSql(
        """CALL sys.create_global_index(table=>'test.T', index_column=>'v', index_type=>'ivf-flat',
          |extra_fields=>'{"flag":"bitmap","tag":"bitmap"}',
          |options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.centroid.nlist=1')""".stripMargin)

      def add(field: String): Boolean = {
        val call =
          s"""CALL sys.add_global_index_fields(table=>'test.T', index_column=>'v',
             |index_type=>'ivf-flat', extra_fields=>'{"$field":"bitmap"}')""".stripMargin
        runSql(call).head.getBoolean(0)
      }

      assert(add("flag"))
      runSql("ALTER TABLE T ALTER COLUMN flag TYPE BIGINT")
      val widenedSnapshot = loadTable("T").snapshotManager().latestSnapshotId()
      val failure = intercept[Exception](add("flag"))
      val message = "Scalar field 'flag' has changed type. Rebuild the centroid index."
      assert(
        Iterator
          .iterate[Throwable](failure)(_.getCause)
          .takeWhile(_ != null)
          .exists(e => Option(e.getMessage).exists(_.contains(message))))
      assert(add("tag"))
      assert(loadTable("T").snapshotManager().latestSnapshotId() == widenedSnapshot)
    }
  }

  test("centroid Bitmap append checks source snapshots and survives callback failure") {
    withTable("T") {
      spark.sql(
        """CREATE TABLE T (id INT, v ARRAY<FLOAT>, status INT, region STRING)
          |TBLPROPERTIES (
          |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true')""".stripMargin)
      spark.sql("INSERT INTO T VALUES (1, array(0.0f, 0.0f), 10, 'old')")
      val create =
        """CALL sys.create_global_index(table=>'test.T', index_column=>'v', index_type=>'ivf-flat',
          |options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.centroid.nlist=1'""".stripMargin
      runSql(s"$create)")
      val add =
        """CALL sys.add_global_index_fields(table=>'test.T', index_column=>'v',
          |index_type=>'ivf-flat', extra_fields=>'{"region":"bitmap"}')""".stripMargin
      val unsupported = intercept[Exception](runSql(add))
      assert(
        Iterator
          .iterate[Throwable](unsupported)(_.getCause)
          .takeWhile(_ != null)
          .exists(e => Option(e.getMessage).exists(_.contains("index with scalar fields"))))
      runSql(s"""$create, extra_fields=>'{"status":"bitmap"}')""")

      val table = loadTable("T")
      val handler = table.store().newIndexFileHandler()
      def currentFiles: Set[IndexFileMeta] = handler
        .scan(table.snapshotManager().latestSnapshot(), "ivf-flat")
        .asScala
        .map(_.indexFile())
        .toSet
      val before = currentFiles
      val messages = CentroidIndexFieldAppender.build(
        spark,
        table,
        "ivf-flat",
        table.rowType().getField("v"),
        Seq(table.rowType().getField("region")).asJava,
        null)
      val paths = table.store().pathFactory().globalIndexFileFactory()
      runSql("UPDATE T SET region = 'new' WHERE id = 1")
      val commit = table.newCommit("stale-bitmap-append")
      try {
        val failure = intercept[Exception](commit.commit(messages))
        assert(
          Iterator
            .iterate[Throwable](failure)(_.getCause)
            .takeWhile(_ != null)
            .exists(
              e => Option(e.getMessage).exists(_.contains("Centroid index source rows changed"))))
      } finally {
        commit.close()
      }
      assert(currentFiles == before)
      assert(before.forall(file => table.fileIO().exists(paths.toPath(file))))

      val callback = classOf[FailingCentroidBitmapAppendCallback].getName
      runSql(s"ALTER TABLE T SET TBLPROPERTIES ('commit.callbacks'='$callback')")
      val publishedFailure = intercept[Exception](runSql(add))
      assert(
        Iterator
          .iterate[Throwable](publishedFailure)(_.getCause)
          .takeWhile(_ != null)
          .exists(e => Option(e.getMessage).contains("Injected Bitmap post-commit failure")))
      assert(currentFiles.forall(file => table.fileIO().exists(paths.toPath(file))))
      assert(runSql("""SELECT id FROM vector_search('T','v',array(0.0f,0.0f),1)
                      |WHERE region = 'new'""".stripMargin).map(_.getInt(0)) == Seq(1))
      assert(runSql(add).head.getBoolean(0))
    }
  }

  test("distributed centroid search applies the shard bitmap before top K") {
    withTable("T") {
      spark.sql("""CREATE TABLE T (id INT, v ARRAY<FLOAT>, status STRING, p INT)
                  |PARTITIONED BY (p) TBLPROPERTIES (
                  |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
                  |'global-index.thread-num'='1',
                  |'vector-index.post-filter.candidates-factor'='1')""".stripMargin)
      spark.sql(
        """INSERT INTO T VALUES
          |(0, array(0.0f, 0.0f), 'near', 0), (1, array(1.0f, 0.0f), NULL, 0),
          |(2, array(0.0f, 0.0f), 'near', 1), (3, array(2.0f, 0.0f), NULL, 1)""".stripMargin)
      spark
        .sql("""CALL sys.create_global_index(
               |table => 'test.T', index_column => 'v', index_type => 'ivf-flat',
               |options => 'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=1',
               |extra_fields => '{"status":"bitmap"}')""".stripMargin)
        .collect()
      withSparkSQLConf("spark.paimon.vector-search.distribute.enabled" -> "true") {
        val ids = spark
          .sql("""SELECT id FROM vector_search('T','v',array(0.0f,0.0f),1,
                 |map('centroid.nprobe','1','ivf.nprobe','1')) WHERE status IS NULL""".stripMargin)
          .collect()
          .map(_.getInt(0))
        assert(ids.toSeq == Seq(1))
      }
    }
  }

  test("centroid field bitmaps apply cross-column OR before top K") {
    withTable("T") {
      spark.sql("""CREATE TABLE T (id INT, v ARRAY<FLOAT>, tenant_id INT, status STRING, p INT)
                  |PARTITIONED BY (p) TBLPROPERTIES (
                  |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
                  |'global-index.thread-num'='1',
                  |'vector-index.post-filter.candidates-factor'='1')""".stripMargin)
      spark.sql("""INSERT INTO T VALUES
                  |(0, array(0.0f, 0.0f), 7, 'private', 0),
                  |(1, array(1.0f, 0.0f), NULL, 'public', 0),
                  |(2, array(2.0f, 0.0f), 42, NULL, 0),
                  |(3, array(3.0f, 0.0f), 42, 'public', 0),
                  |(4, array(4.0f, 0.0f), NULL, NULL, 0),
                  |(5, array(0.1f, 0.0f), 7, 'private', 1)""".stripMargin)
      spark
        .sql("""CALL sys.create_global_index(
               |table => 'test.T', index_column => 'v', index_type => 'ivf-flat',
               |options => 'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=1,ivf-flat.nlist=1',
               |extra_fields => '{"tenant_id":"bitmap","status":"bitmap"}')""".stripMargin)
        .collect()

      def nearest(predicate: String, limit: Int = 1): Seq[Int] =
        spark
          .sql(s"""SELECT id FROM vector_search('T','v',array(0.0f,0.0f),$limit,
                  |map('centroid.nprobe','1','ivf.nprobe','1')) WHERE $predicate ORDER BY id""".stripMargin)
          .collect()
          .map(_.getInt(0))
          .toSeq

      val crossColumnOr = "tenant_id = 42 OR status = 'public'"
      for (distributed <- Seq(false, true)) {
        withSparkSQLConf("spark.paimon.vector-search.distribute.enabled" -> distributed.toString) {
          assert(nearest(crossColumnOr) == Seq(1))
          assert(nearest("status = 'public' OR tenant_id = 42", 4) == Seq(1, 2, 3))
          assert(nearest(s"($crossColumnOr) AND status IS NULL") == Seq(2))
          assert(
            nearest("(tenant_id = 42 AND status IS NULL) OR status = 'public'", 3) ==
              Seq(1, 2, 3))
          assert(nearest("tenant_id = 99 OR status = 'public'") == Seq(1))
          assert(nearest("tenant_id = 99 OR status = 'missing'").isEmpty)
          assert(nearest("tenant_id = 42 OR id = 0") == Seq(0))
          assert(nearest("status LIKE 'priv%' OR tenant_id = 42") == Seq(0))
        }
      }
    }
  }

  test("centroid shard bitmaps apply negated predicates before top K") {
    withTable("T") {
      spark.sql("""CREATE TABLE T (id INT, v ARRAY<FLOAT>, status STRING, p INT)
                  |PARTITIONED BY (p) TBLPROPERTIES (
                  |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
                  |'global-index.thread-num'='1')""".stripMargin)

      // In each shard, the deleted rows fill the default post-filter window for top K = 1.
      val deletedRows = for (p <- 0 to 1; i <- 0 until 12) yield {
        s"(${p * 100 + i}, array($i.0f, 0.0f), 'deleted', $p)"
      }
      val otherRows = Seq(
        "(12, array(12.0f, 0.0f), NULL, 0)",
        "(13, array(13.0f, 0.0f), 'archived', 0)",
        "(14, array(14.0f, 0.0f), 'active', 0)",
        "(112, array(15.0f, 0.0f), NULL, 1)",
        "(113, array(16.0f, 0.0f), 'archived', 1)",
        "(114, array(17.0f, 0.0f), 'active', 1)"
      )
      spark.sql(s"INSERT INTO T VALUES ${(deletedRows ++ otherRows).mkString(", ")}")
      spark
        .sql("""CALL sys.create_global_index(
               |table => 'test.T', index_column => 'v', index_type => 'ivf-flat',
               |options => 'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=1,ivf-flat.nlist=1',
               |extra_fields => '{"status":"bitmap"}')""".stripMargin)
        .collect()

      def nearest(predicate: String): Seq[Int] =
        spark
          .sql(s"""SELECT id FROM vector_search('T','v',array(0.0f,0.0f),1,
                  |map('centroid.nprobe','1','ivf.nprobe','1')) WHERE $predicate""".stripMargin)
          .collect()
          .map(_.getInt(0))
          .toSeq

      val excluded = "'deleted', 'archived'"
      // Lists longer than 20 produce a NotIn leaf instead of a conjunction of NotEqual leaves.
      val longExcluded = (excluded +: (1 to 19).map(i => s"'unused-$i'")).mkString(", ")
      for (distributed <- Seq(false, true)) {
        withSparkSQLConf("spark.paimon.vector-search.distribute.enabled" -> distributed.toString) {
          assert(nearest("status <> 'deleted'") == Seq(13))
          assert(nearest(s"status NOT IN ($excluded)") == Seq(14))
          assert(nearest(s"status NOT IN ($longExcluded)") == Seq(14))
          assert(nearest(s"status NOT IN ($longExcluded, NULL)").isEmpty)
          assert(nearest("status <> 'deleted' OR status IS NULL") == Seq(12))
          assert(nearest("status <> 'deleted' OR id = 0") == Seq(0))
        }
      }
    }
  }

  test("centroid vector search preserves Spark signed-zero comparisons before top K") {
    withTable("T") {
      spark.sql("""CREATE TABLE T (id INT, v ARRAY<FLOAT>, f FLOAT, d DOUBLE, p INT)
                  |PARTITIONED BY (p) TBLPROPERTIES (
                  |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
                  |'global-index.thread-num'='1')""".stripMargin)
      spark.sql("""INSERT INTO T VALUES
                  |(1, array(0.0f, 0.0f), CAST('-0.0' AS FLOAT), CAST('-0.0' AS DOUBLE), 0),
                  |(2, array(1.0f, 0.0f), 0.0f, 0.0d, 0),
                  |(3, array(2.0f, 0.0f), 1.0f, 1.0d, 0),
                  |(4, array(3.0f, 0.0f), 0.0f, 0.0d, 1)""".stripMargin)
      val zeros = spark.sql("SELECT f, d FROM T WHERE id IN (1, 2) ORDER BY id").collect()
      assert(
        zeros.map(row => java.lang.Float.floatToRawIntBits(row.getFloat(0))).toSeq ==
          Seq(Int.MinValue, 0))
      assert(
        zeros.map(row => java.lang.Double.doubleToRawLongBits(row.getDouble(1))).toSeq ==
          Seq(Long.MinValue, 0L))

      spark
        .sql("""CALL sys.create_global_index(
               |table => 'test.T', index_column => 'v', index_type => 'ivf-flat',
               |options => 'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=1,ivf-flat.nlist=1',
               |extra_fields => '{"f":"bitmap","d":"bitmap"}')""".stripMargin)
        .collect()

      val options = "map('centroid.nprobe','1','ivf.nprobe','1')"
      def ids(sql: String): Seq[Int] = spark.sql(sql).collect().map(_.getInt(0)).toSeq
      def nearest(predicate: String): Seq[Int] =
        ids(s"SELECT id FROM vector_search('T','v',array(0.0f,0.0f),1,$options) WHERE $predicate")

      val notZero = "d <> 0.0d"
      val mixedEquality = "d = 0.0d OR f <> 0.0f"
      val mixedRange = "d >= 0.0d OR f <> 0.0f"
      val includesZero =
        Seq(mixedEquality, mixedRange, "d = 0.0d", "d IN (0.0d, 99.0d)", "d BETWEEN 0.0d AND 1.0d")
      for (distributed <- Seq(false, true)) {
        withSparkSQLConf("spark.paimon.vector-search.distribute.enabled" -> distributed.toString) {
          includesZero.foreach {
            predicate =>
              withClue(s"distributed=$distributed, $predicate: ") {
                assert(nearest(predicate) == Seq(1))
              }
          }
          assert(nearest("d > 0.0d OR f < 0.0f") == Seq(3))

          for ((field, dataType) <- Seq("f" -> "FLOAT", "d" -> "DOUBLE")) {
            val extra = (99 to 118).map(n => s"CAST($n AS $dataType)")
            for (sign <- Seq("0.0", "-0.0")) {
              val zero = s"CAST('$sign' AS $dataType)"
              val predicates = Seq(
                s"$field <> $zero",
                s"$field NOT IN ($zero, ${extra.head})",
                s"$field NOT IN ($zero, ${extra.mkString(", ")})")
              predicates.foreach {
                predicate =>
                  withClue(s"distributed=$distributed, $predicate: ") {
                    assert(nearest(predicate) == Seq(3))
                  }
              }
            }
          }
          assert(nearest(s"$notZero AND id >= 0") == Seq(3))
        }
      }

      assert(ids(s"""SELECT r.id FROM (SELECT v FROM T WHERE id = 1) AS q, LATERAL (
                    |  SELECT id FROM vector_search('T','v',q.v,1,$options) WHERE $mixedRange
                    |) AS r""".stripMargin) == Seq(1))
      assert(
        ids(s"""SELECT id FROM hybrid_search('T',
               |array(named_struct('field','v','query_vector',array(0.0f,0.0f),
               |'limit',1,'options',$options)), array(), 1) WHERE $mixedEquality""".stripMargin) ==
          Seq(1))
    }
  }

  private def build(): Unit = {
    spark
      .sql(
        """CALL sys.create_global_index(
          |table => 'test.T', index_column => 'v', index_type => 'ivf-pq',
          |partitions => 'p=0',
          |options => 'ivf-pq.sharding=centroid,ivf-pq.centroid.nlist=4,ivf-pq.pq.m=1')""".stripMargin)
      .collect()
  }

  private def nearest(id: Int): Int = {
    spark
      .sql(s"""SELECT id FROM vector_search(
              |'T', 'v', array($id.0f, ${id % 17}.0f), 1,
              |map('ivf.nprobe', '1'))""".stripMargin)
      .collect()
      .head
      .getInt(0)
  }

  test("automatic inner product routing preserves maximum scores under query scaling") {
    withTable("T") {
      spark.sql("""CREATE TABLE T (id INT, v ARRAY<FLOAT>) TBLPROPERTIES (
                  |'bucket'='-1', 'row-tracking.enabled'='true',
                  |'data-evolution.enabled'='true')""".stripMargin)
      spark.sql("""INSERT INTO T SELECT cast(id AS INT), array(cast(
                  |(CASE WHEN id<32 THEN 1 WHEN id<64 THEN 2 WHEN id<96 THEN 4 ELSE 100 END)
                  |+ 0.001 * (id % 32) AS FLOAT), 0.0f) FROM range(128)""".stripMargin)
      spark.sql(
        """CALL sys.create_global_index(table=>'test.T',index_column=>'v',
          |index_type=>'ivf-flat', options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,
          |ivf-flat.centroid.nlist=4,ivf-flat.nlist=1,
          |ivf-flat.train.sample-ratio=1')""".stripMargin.replace("\n", ""))
      Seq("1.0f", "100.0f").foreach {
        q =>
          val ids = spark
            .sql(s"""SELECT id FROM vector_search('T','v',array($q,0.0f),10)
                    |ORDER BY id""".stripMargin)
            .collect()
            .map(_.getInt(0))
            .toSeq
          assert(ids == (118 until 128))
      }
    }
  }

  test("cosine refinement uses the build metric for scalar and batch search") {
    withTable("T") {
      spark.sql("""CREATE TABLE T (id INT, v ARRAY<FLOAT>, p INT) PARTITIONED BY (p) TBLPROPERTIES (
                  |'bucket'='-1', 'row-tracking.enabled'='true',
                  |'data-evolution.enabled'='true')""".stripMargin)
      spark.sql("INSERT INTO T VALUES (0,cast(NULL AS ARRAY<FLOAT>),0)")
      spark.sql(
        """CALL sys.create_global_index(table=>'test.T',index_column=>'v',
          |index_type=>'ivf-pq',partitions=>'p=0',
          |options=>'ivf-pq.sharding=centroid,ivf-pq.dimension=2,ivf-pq.pq.m=1')""".stripMargin)
      spark.sql("""INSERT INTO T SELECT /*+ COALESCE(1) */ * FROM VALUES
                  |(1,array(1.0f,0.0f),1),(2,array(10.0f,10.0f),1) AS x(id,v,p)""".stripMargin)
      // The empty marker still covers p=0. It must not supply its inner-product metric
      // to an exact search over p=1, with either the default L2 or an explicit cosine metric.
      spark.sql("ALTER TABLE T SET TBLPROPERTIES ('vector-index.search-mode'='detail')")
      def rawNearest(): Int = spark
        .sql("SELECT id FROM vector_search('T','v',array(1.0f,0.0f),1)")
        .collect()
        .head
        .getInt(0)
      assert(rawNearest() == 1)
      spark.sql("ALTER TABLE T SET TBLPROPERTIES ('fields.v.metric'='cosine')")
      assert(rawNearest() == 1)
      val rawBatch = loadTable("T")
        .newBatchVectorSearchBuilder()
        .withVectorColumn("v")
        .withVectors(Array(Array(1.0f, 0.0f), Array(0.0f, 1.0f)))
        .withLimit(1)
        .executeBatchLocal()
      assert(rawBatch.get(0).results().toArray(1).toSeq == Seq(1L))
      assert(rawBatch.get(1).results().toArray(1).toSeq == Seq(2L))
      spark.sql("ALTER TABLE T UNSET TBLPROPERTIES ('fields.v.metric')")
      spark.sql(
        """CALL sys.create_global_index(table=>'test.T',index_column=>'v',
          |index_type=>'ivf-pq',partitions=>'p=1',options=>'ivf-pq.sharding=centroid,ivf-pq.dimension=2,
          |ivf-pq.distance.metric=cosine,ivf-pq.centroid.nlist=1,
          |ivf-pq.nlist=1,ivf-pq.pq.m=1')""".stripMargin
          .replace("\n", ""))
      val query = Array(1.0f, 0.0f)
      val ids = spark
        .sql("""SELECT id FROM vector_search('T','v',array(1.0f,0.0f),1,
               |map('ivf.refine_factor','2'))""".stripMargin)
        .collect()
      assert(ids.map(_.getInt(0)).toSeq == Seq(1))
      val batch = loadTable("T")
        .newBatchVectorSearchBuilder()
        .withVectorColumn("v")
        .withVectors(Array(query, Array(0.0f, 1.0f)))
        .withLimit(1)
        .withOption("ivf.refine_factor", "2")
        .executeBatchLocal()
      assert(batch.get(0).results().toArray(1).toSeq == Seq(1L))
      assert(batch.get(1).results().toArray(1).toSeq == Seq(2L))
    }
  }

  test("centroid build routes absolute IDs, preserves raw coverage and atomically rebuilds") {
    withTable("T") {
      spark.sql("""CREATE TABLE T (id INT, v ARRAY<FLOAT>, p INT) PARTITIONED BY (p)
                  |TBLPROPERTIES (
                  |'bucket' = '-1',
                  |'row-tracking.enabled' = 'true',
                  |'data-evolution.enabled' = 'true',
                  |'deletion-vectors.enabled' = 'true',
                  |'vector-index.search-mode' = 'detail',
                  |'ivf-pq.dimension' = '2',
                  |'ivf-pq.metric' = 'l2',
                  |'global-index.thread-num' = '1',
                  |'global-index.row-count-per-shard' = '64',
                  |'global-index.build.max-parallelism' = '2')""".stripMargin)
      def insert(from: Int, to: Int, partition: Int): Unit = {
        spark.sql(s"""INSERT INTO T SELECT cast(id AS INT),
                     |array(cast(id AS FLOAT), cast(id % 17 AS FLOAT)), $partition
                     |FROM range($from, $to)""".stripMargin)
      }
      insert(-64, 0, 2)
      insert(0, 128, 0)
      insert(128, 256, 1)
      insert(256, 384, 0)
      build()
      val table = loadTable("T")
      def indexes: Seq[IndexFileMeta] =
        table
          .store()
          .newIndexFileHandler()
          .scan(table.snapshotManager().latestSnapshot(), "ivf-pq")
          .asScala
          .map(_.indexFile())
          .toSeq

      val firstFiles = indexes.map(_.fileName()).toSet
      val byRange = indexes.groupBy(
        f => (f.globalIndexMeta().rowRangeStart(), f.globalIndexMeta().rowRangeEnd()))
      assert(byRange.keySet == Set((64L, 191L), (320L, 447L)))
      byRange.values.foreach {
        group =>
          assert(group.size == 5)
          assert(group.count(CentroidIndexMeta.isRoutingModel) == 1)
      }
      assert(nearest(300) == 300)
      // Partition 1 lies inside the indexed partition's min/max envelope, but is unindexed.
      assert(nearest(200) == 200)

      build()
      assert(indexes.size == 10)
      assert(indexes.map(_.fileName()).toSet.intersect(firstFiles).isEmpty)
      assert(nearest(300) == 300)
      assert(nearest(200) == 200)

      def filteredIds(): Seq[Int] =
        spark
          .sql("""SELECT id FROM vector_search('T', 'v', array(300.0f, 11.0f), 1,
                 |map('ivf.nprobe', '4')) WHERE id = 300""".stripMargin)
          .collect()
          .map(_.getInt(0))
          .toSeq

      // Post-filtering before the scalar index exists must preserve absolute IDs.
      assert(filteredIds() == Seq(300))
      spark
        .sql("CALL sys.create_global_index(table => 'test.T', index_column => 'id', index_type => 'btree')")
        .collect()
      val btreeRanges = table
        .store()
        .newIndexFileHandler()
        .scan(table.snapshotManager().latestSnapshot(), "btree")
        .asScala
        .filter(_.partition().getInt(0) == 0)
        .map(_.indexFile().globalIndexMeta().rowRange())
        .toSet
      assert(btreeRanges == indexes.map(_.globalIndexMeta().rowRange()).toSet)
      assert(filteredIds() == Seq(300))
      spark.sql("DELETE FROM T WHERE p = 0 AND id = 300")
      assert(nearest(300) != 300)

      spark.sql("INSERT INTO T VALUES (999, CAST(NULL AS ARRAY<FLOAT>), 3)")
      spark
        .sql("""CALL sys.create_global_index(table => 'test.T', index_column => 'v',
               |index_type => 'ivf-pq',
               |options => 'ivf-pq.sharding=centroid,ivf-pq.centroid.nlist=4,ivf-pq.pq.m=1')""".stripMargin)
        .collect()
      val routers = indexes.filter(CentroidIndexMeta.isRoutingModel)
      assert(
        routers
          .map(f => (f.globalIndexMeta().rowRangeStart(), f.globalIndexMeta().rowRangeEnd()))
          .toSet ==
          Set((0L, 63L), (64L, 191L), (192L, 319L), (320L, 447L), (448L, 448L)))
      assert(routers.size == 5)
      assert(indexes.count(_.globalIndexMeta().rowRangeStart() == 448L) == 1)
      assert(routers.exists(f => f.globalIndexMeta().rowRangeStart() == 448L && f.fileSize() == 0L))
      assert(nearest(200) == 200)

      def fileRanges = indexes.map(f => f.fileName() -> f.globalIndexMeta().rowRange()).toMap
      val before = fileRanges
      assert(new DataEvolutionRowIdReassigner(table).reassign().reassigned)
      val after = fileRanges
      assert(after.keySet == before.keySet)
      assert(after != before)
      assert(nearest(301) == 301)
      assert(nearest(300) != 300)
    }
  }
  Seq(true, false).foreach {
    centroidFirst =>
      test(
        s"range and centroid partitions share vector search with centroid built first=$centroidFirst") {
        withTable("T") {
          spark.sql(
            """CREATE TABLE T (id INT, v ARRAY<FLOAT>, p INT) PARTITIONED BY (p)
              |TBLPROPERTIES ('bucket'='-1', 'row-tracking.enabled'='true',
              |'data-evolution.enabled'='true', 'vector-index.search-mode'='detail',
              |'fields.v.dimension'='2', 'fields.v.metric'='l2',
              |'global-index.thread-num'='1', 'global-index.row-count-per-shard'='32')""".stripMargin)
          Seq(0, 1, 2).foreach {
            part =>
              val first = if (part == 2) 5000 else 0
              spark.sql(s"""INSERT INTO T SELECT CAST(id + ${part * 128} AS INT),
                           |array(CAST(IF(id = 0, $first, 1000 + id) AS FLOAT), 0.0f), $part
                           |FROM range(0, 128, 1, 1)""".stripMargin)
          }
          // Give the routed layout two disjoint ranges so the SQL query opens readers on workers.
          spark.sql("INSERT INTO T VALUES (9000, array(9000.0f,0.0f), 0)")
          val builds = Seq(("centroid", 0), ("range", 1))
          (if (centroidFirst) builds else builds.reverse).foreach {
            case (layout, part) =>
              spark
                .sql(
                  s"""CALL sys.create_global_index(table => 'test.T', index_column => 'v',
                     |index_type => 'ivf-pq', partitions => 'p=$part',
                     |options => 'ivf-pq.sharding=$layout,ivf-pq.centroid.nlist=2,ivf-pq.nlist=2,ivf-pq.pq.m=1')""".stripMargin)
                .collect()
          }

          val ids = spark
            .sql("""SELECT id FROM vector_search('T','v',array(0.0f,0.0f),2,
                   |map('ivf.nprobe','2','centroid.nprobe','2'))""".stripMargin)
            .collect()
            .map(_.getInt(0))
            .toSet
          assert(ids == Set(0, 128))

          val table = loadTable("T")
          val local = table
            .newVectorSearchBuilder()
            .withVectorColumn("v")
            .withVector(Array(0.0f, 0.0f))
            .withLimit(2)
            .withOption("centroid.nprobe", "2")
            .withOption("ivf.nprobe", "2")
            .executeLocal()
          assert(local.results().toArray(2).toSet == Set(0L, 128L))
          val batch = table
            .newBatchVectorSearchBuilder()
            .withVectorColumn("v")
            .withVectors(Array(Array(0.0f, 0.0f), Array(5000.0f, 0.0f)))
            .withLimit(2)
            .withOption("centroid.nprobe", "2")
            .withOption("ivf.nprobe", "2")
            .executeBatchLocal()
          assert(batch.get(0).results().toArray(2).toSet == Set(0L, 128L))
          assert(batch.get(1).results().contains(256L))
        }
      }
  }

  test("a large centroid range uses the map slots when built with a singleton range") {
    withTable("T") {
      spark.sql("""CREATE TABLE T (v ARRAY<FLOAT>, p INT) PARTITIONED BY (p) TBLPROPERTIES (
                  |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
                  |'global-index.row-count-per-shard'='16',
                  |'global-index.build.max-parallelism'='2')""".stripMargin)
      spark.sql("""INSERT INTO T PARTITION(p=0) SELECT array(cast(id AS FLOAT),1.0f)
                  |FROM range(256)""".stripMargin)
      spark.sql("INSERT INTO T PARTITION(p=1) VALUES (array(1.0f,1.0f))")

      val sc = spark.sparkContext
      val group = s"centroid-skew-${System.nanoTime()}"
      sc.setJobGroup(group, group)
      try {
        spark
          .sql("""CALL sys.create_global_index(table=>'test.T', index_column=>'v',
                 |index_type=>'ivf-flat', options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,
                 |ivf-flat.centroid.nlist=2')""".stripMargin.replace("\n", ""))
          .collect()
      } finally {
        sc.clearJobGroup()
      }
      val tracker = sc.statusTracker
      val mapWidths = tracker
        .getJobIdsForGroup(group)
        .flatMap(id => tracker.getJobInfo(id).toSeq.flatMap(_.stageIds))
        .distinct
        .flatMap(id => tracker.getStageInfo(id).toSeq)
        .filter(_.name.startsWith("mapPartitionsWithIndex at CentroidGlobalIndexTopoBuilder"))
        .map(_.numTasks)
      assert(mapWidths.sorted.toSeq == Seq(1, 2))
    }
  }

  test("distributed training preserves the model across sparse splits and different task counts") {
    withTable("T") {
      spark.sql(
        """CREATE TABLE T (id INT, v ARRAY<FLOAT>) TBLPROPERTIES (
          |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
          |'deletion-vectors.enabled'='true', 'vector-index.search-mode'='fast',
          |'fields.v.index-options'='{"sharding":"centroid"}', 'ivf-flat.dimension'='2', 'ivf-flat.metric'='l2',
          |'global-index.row-count-per-shard'='32',
          |'global-index.build.max-parallelism'='4')""".stripMargin)
      spark.sql("""INSERT INTO T SELECT cast(id AS INT),
                  |CASE WHEN id = 4 OR id >= 192 THEN array(cast(id AS FLOAT), 1.0f)
                  |ELSE cast(NULL AS ARRAY<FLOAT>) END FROM range(256)""".stripMargin)
      spark.sql("DELETE FROM T WHERE id = 200")
      def buildModel(): Array[Byte] = {
        spark.sql(
          """CALL sys.create_global_index(table => 'test.T', index_column => 'v',
            |index_type => 'ivf-flat',
            |options => 'ivf-flat.centroid.nlist=2,ivf-flat.train.sample-ratio=0.125')""".stripMargin)
        val table = loadTable("T")
        val model = table
          .store()
          .newIndexFileHandler()
          .scan(table.snapshotManager().latestSnapshot(), "ivf-flat")
          .asScala
          .map(_.indexFile())
          .find(f => CentroidIndexMeta.isRoutingModel(f))
          .get
        val path = table.store().pathFactory().globalIndexFileFactory().toPath(model)
        val in = table.fileIO().newInputStream(path)
        try VectorTrainingModelIO.read(in, model.fileSize())
        finally in.close()
      }
      val fourTasks = buildModel()
      spark.sql("ALTER TABLE T SET TBLPROPERTIES ('global-index.build.max-parallelism'='2')")
      assert(fourTasks.sameElements(buildModel()))
      def nearest(id: Int): Int =
        spark
          .sql(s"""SELECT id FROM vector_search('T','v',array($id.0f,1.0f),1,
                  |map('centroid.nprobe','2'))""".stripMargin)
          .collect()
          .head
          .getInt(0)
      assert(nearest(4) == 4)
      assert(nearest(255) == 255)
      assert(nearest(200) != 200)
    }
  }

  Seq("ivf-flat", "ivf-pq", "ivf-sq", "ivf-rq", "diskann").foreach {
    kind =>
      test(s"$kind centroid SQL build, read, filter and range rebuild") {
        withTable("T") {
          spark.sql(s"""CREATE TABLE T (id INT, v ARRAY<FLOAT>)
                       |TBLPROPERTIES ('bucket'='-1', 'row-tracking.enabled'='true',
                       |'data-evolution.enabled'='true', 'deletion-vectors.enabled'='true',
                       |'vector-index.search-mode'='fast', 'fields.v.dimension'='4',
                       |'fields.v.metric'='l2', 'global-index.row-count-per-shard'='64',
                       |'global-index.build.max-parallelism'='2')""".stripMargin)
          spark.sql(
            """INSERT INTO T SELECT cast(id AS INT),
              |array(cast(id AS FLOAT), cast(id % 17 AS FLOAT),
              |cast(id % 23 AS FLOAT), cast(id % 31 AS FLOAT)) FROM range(0, 256)""".stripMargin)
          def create(layout: String): Unit = {
            val pq = if (kind == "ivf-pq" || kind == "diskann") s",$kind.pq.m=1" else ""
            spark
              .sql(
                s"""CALL sys.create_global_index(table => 'test.T', index_column => 'v',
                   |index_type => '$kind', options => '$kind.sharding=$layout,$kind.centroid.nlist=4$pq')""".stripMargin)
              .collect()
          }
          def nearest(mode: String): Array[Int] = {
            val opts =
              if (kind == "diskann" && mode == "centroid-based")
                "map('centroid.nprobe','4','diskann.l_search','256')"
              else if (kind == "diskann") "map('diskann.l_search','256')"
              else if (mode == "centroid-based") "map('centroid.nprobe','2','ivf.nprobe','3')"
              else "map('ivf.nprobe','4')"
            spark
              .sql(s"""SELECT id FROM vector_search('T','v',array(200.0f,13.0f,16.0f,14.0f),1,
                      |$opts) WHERE id >= 192""".stripMargin)
              .collect()
              .map(_.getInt(0))
          }
          create("centroid")
          val table = loadTable("T")
          val files = table
            .store()
            .newIndexFileHandler()
            .scan(table.snapshotManager().latestSnapshot(), kind)
            .asScala
            .map(_.indexFile())
          assert(files.size == 5 && files.count(f => CentroidIndexMeta.isRoutingModel(f)) == 1)
          assert(nearest("centroid-based").toSeq == Seq(200))
          val centroids = files
            .filterNot(f => CentroidIndexMeta.isRoutingModel(f))
            .map(
              f =>
                CentroidIndexMeta
                  .file(f, table.store().pathFactory().globalIndexFileFactory())
                  .asInstanceOf[CentroidIndexFile]
                  .centroid())
          assert(centroids.toSet == Set(0, 1, 2, 3))
          spark
            .sql(s"""CALL sys.drop_global_index(table => 'test.T', index_column => 'v',
                    |index_type => '$kind')""".stripMargin)
            .collect()
          spark.sql(s"ALTER TABLE T SET TBLPROPERTIES ('$kind.sharding'='centroid')")
          create("range")
          val rangeFiles = table
            .store()
            .newIndexFileHandler()
            .scan(table.snapshotManager().latestSnapshot(), kind)
            .asScala
          assert(rangeFiles.nonEmpty)
          assert(
            rangeFiles.forall(
              f => !CentroidIndexMeta.isWrapped(f.indexFile().globalIndexMeta().indexMeta())))
          assert(nearest("range-based").toSeq == Seq(200))
        }
      }
  }

}

class FailingCentroidBitmapAppendCallback extends CommitCallback {

  override def call(context: CommitCallback.Context): Unit = {
    if (context.snapshot.commitUser().startsWith("global-index-add-fields-")) {
      throw new RuntimeException("Injected Bitmap post-commit failure")
    }
  }

  override def retry(committable: ManifestCommittable): Unit = {}

  override def close(): Unit = {}
}
