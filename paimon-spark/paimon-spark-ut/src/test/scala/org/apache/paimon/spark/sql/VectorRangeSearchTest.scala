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
import org.apache.paimon.data.{BlobDescriptor, GenericArray, GenericRow, Timestamp}
import org.apache.paimon.predicate.VectorDistanceRange
import org.apache.paimon.schema.Schema
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.spark.catalyst.plans.logical.LateralVectorSearch
import org.apache.paimon.spark.execution.LateralVectorSearchExec
import org.apache.paimon.types.DataTypes

import org.apache.spark.{SparkConf, SparkException}
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageSubmitted, StageInfo}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.paimon.Utils

import scala.collection.mutable

class VectorRangeSearchTest extends PaimonSparkTestBase {

  override protected def sparkConf: SparkConf =
    super.sparkConf
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")

  test("batch range search writes scored rows for each outer query") {
    withTable("range_reference", "range_hits") {
      spark.sql("""
                  |CREATE TABLE range_reference (id INT, v ARRAY<FLOAT>)
                  |TBLPROPERTIES (
                  |  'bucket' = '-1',
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true',
                  |  'vector-search.lateral-join.batch-size' = '2')
                  |""".stripMargin)
      spark.sql("""
                  |INSERT INTO range_reference VALUES
                  |  (1, array(0.0F, 0.0F)),
                  |  (2, array(0.5F, 0.0F)),
                  |  (3, array(1.0F, 0.0F)),
                  |  (4, array(3.0F, 0.0F))
                  |""".stripMargin)
      spark.sql("CREATE TABLE range_hits (query_id INT, ref_id INT, score FLOAT)")

      val queries = """
                      |(SELECT /*+ REPARTITION(2) */ * FROM VALUES
                      | (10, array(0.0F, 0.0F)),
                      | (20, array(1.0F, 0.0F)),
                      | (30, cast(NULL AS ARRAY<FLOAT>)),
                      | (40, array(0.0F, 0.0F))
                      | AS input(query_id, v)) q
                      |""".stripMargin
      spark.sql(s"""
                   |INSERT INTO range_hits
                   |SELECT q.query_id, r.id, r.__paimon_search_score
                   |FROM $queries, LATERAL (
                   |  SELECT id, __paimon_search_score
                   |  FROM vector_search('range_reference', 'v', q.v, 0, map('max_distance', 1.0D))
                   |) r
                   |""".stripMargin)

      val rows = spark.sql("SELECT query_id, ref_id, score FROM range_hits").collect()
      assert(rows.length == 9)
      assert(
        rows.map(row => (row.getInt(0), row.getInt(1), row.getFloat(2))).toSet ==
          Set(
            (10, 1, 1f),
            (10, 2, 0.8f),
            (10, 3, 0.5f),
            (20, 1, 0.5f),
            (20, 2, 0.8f),
            (20, 3, 1f),
            (40, 1, 1f),
            (40, 2, 0.8f),
            (40, 3, 0.5f)))

      val metadataOnly = spark
        .sql(s"""
                |SELECT q.query_id, r._ROW_ID, r.__paimon_search_score
                |FROM $queries, LATERAL (
                |  SELECT _ROW_ID, __paimon_search_score
                |  FROM vector_search('range_reference', 'v', q.v, 0, map('max_distance', 1.0D))
                |) r
                |""".stripMargin)
        .collect()
      assert(metadataOnly.length == 9)
      assert(metadataOnly.forall(row => row.getLong(1) >= 0 && row.getFloat(2) >= 0.5f))
      assert(
        spark
          .sql("""
                 |SELECT count(*) FROM vector_search(
                 |  'range_reference', 'v', array(0.0F, 0.0F), 0, map('max_distance', 1.0D))
                 |""".stripMargin)
          .head()
          .getLong(0) == 3L)
      withSQLConf("spark.sql.ansi.enabled" -> "true") {
        assert(
          spark
            .sql("""
                   |SELECT count(*) FROM vector_search(
                   |  'range_reference', 'v', array(0.0F, 0.0F),
                   |  0, 'max_distance=1.0;vector-index.search-mode=fast;ivf.nprobe=1')
                   |""".stripMargin)
            .head()
            .getLong(0) == 0L)
        assert(
          spark
            .sql("""
                   |SELECT count(*) FROM vector_search(
                   |  'range_reference', 'v', array(0.0F, 0.0F),
                   |  0, map('max_distance', '1.0', 'ivf.nprobe', '1'))
                   |""".stripMargin)
            .head()
            .getLong(0) == 3L)
      }

      spark
        .sql("""
               |CALL sys.create_global_index(
               |  table => 'range_reference', index_column => 'v', index_type => 'ivf-flat',
               |  options => 'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=1')
               |""".stripMargin)
        .collect()
      val indexed = spark
        .sql(s"""
                |SELECT q.query_id, r.id, r.__paimon_search_score
                |FROM $queries, LATERAL (
                |  SELECT id, __paimon_search_score
                |  FROM vector_search('range_reference', 'v', q.v,
                |    0, map('min_distance', '0.25', 'max_distance', '1.0',
                |      'vector-index.search-mode', 'fast', 'ivf.nprobe', '1'))
                |  WHERE id <> 3
                |) r
                |""".stripMargin)
        .collect()
      assert(indexed.length == 4)
      assert(
        indexed.map(row => (row.getInt(0), row.getInt(1), row.getFloat(2))).toSet ==
          Set((10, 2, 0.8f), (20, 1, 0.5f), (20, 2, 0.8f), (40, 2, 0.8f)))

      spark.sql("INSERT INTO range_reference VALUES (5, array(0.0F, 1.0F))")
      spark
        .sql("""
               |CALL sys.create_global_index(
               |  table => 'range_reference', index_column => 'v', index_type => 'ivf-flat',
               |  options => 'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=1')
               |""".stripMargin)
        .collect()
      assert(
        spark
          .sql("""
                 |SELECT id FROM vector_search(
                 |  'range_reference', 'v', array(0.0F, 0.0F),
                 |  0, map('min_distance', '1.0', 'max_distance', '1.0',
                 |    'vector-index.search-mode', 'fast'))
                 |""".stripMargin)
          .collect()
          .map(_.getInt(0))
          .toSet == Set(3, 5))
    }
  }

  test("range search collects full rows and scores across partitions") {
    withTable("range_partitioned") {
      spark.sql("""
                  |CREATE TABLE range_partitioned (id INT, v ARRAY<FLOAT>, part INT)
                  |PARTITIONED BY (part)
                  |TBLPROPERTIES ('bucket' = '-1', 'row-tracking.enabled' = 'true',
                  |               'data-evolution.enabled' = 'true')
                  |""".stripMargin)
      spark.sql("""
                  |INSERT INTO range_partitioned VALUES
                  | (1, array(0.0F, 0.0F), 1),
                  | (2, array(1.0F, 0.0F), 2),
                  | (3, array(2.0F, 0.0F), 3)
                  |""".stripMargin)
      val constant =
        "vector_search('range_partitioned', 'v', array(0.0F, 0.0F), 0, map('max_distance', 1.0D))"
      assert(
        spark.sql(s"SELECT * FROM $constant").collect().map(_.getAs[Int]("id")).toSet ==
          Set(1, 2))
      assert(
        spark
          .sql(s"SELECT id, __paimon_search_score FROM $constant")
          .collect()
          .map(row => (row.getInt(0), row.getFloat(1)))
          .toSet == Set((1, 1f), (2, 0.5f)))
      val randomValues = spark.sql(s"SELECT rand(42) FROM $constant").collect().map(_.getDouble(0))
      assert(randomValues.length == 2)
      assert(randomValues.forall(value => value >= 0.0 && value < 1.0))
      withSparkSQLConf("spark.paimon.read.allow.fullScan" -> "false") {
        val error = intercept[IllegalArgumentException] {
          spark.sql(s"SELECT id FROM $constant WHERE part = 1").collect()
        }
        assert(error.getMessage.contains("spark.paimon.read.allow.fullScan=true"))
      }
      assert(
        spark
          .sql("""
                 |SELECT id FROM vector_search(
                 |  'range_partitioned', 'v', array(0.0F, 0.0F), 0L, map('min_distance', 1L))
                 |""".stripMargin)
          .collect()
          .map(_.getInt(0))
          .toSet == Set(2, 3))
      assert(
        spark
          .sql("""
                 |SELECT id FROM vector_search('range_partitioned', 'v', array(0.0F, 0.0F),
                 |  0, map('min_distance', 1.0, 'max_distance', 1.0))
                 |""".stripMargin)
          .collect()
          .map(_.getInt(0))
          .toList == List(2))

      val lateral = """
                      |FROM VALUES (10, array(0.0F, 0.0F)) AS q(query_id, query_vector),
                      |LATERAL (
                      | SELECT * FROM vector_search('range_partitioned', 'v',
                      |   q.query_vector, 0, map('max_distance', 1.0D))
                      |) r
                      |""".stripMargin
      assert(
        spark.sql(s"SELECT * $lateral").collect().map(_.getAs[Int]("id")).toSet ==
          Set(1, 2))
      assert(
        spark
          .sql(s"SELECT r.id, r.__paimon_search_score $lateral")
          .collect()
          .map(row => (row.getInt(0), row.getFloat(1)))
          .toSet == Set((1, 1f), (2, 0.5f)))

      val scoresOnly = spark.sql(s"SELECT _ROW_ID, __paimon_search_score FROM $constant")
      val orderedIds =
        spark.sql(s"SELECT id FROM $constant ORDER BY __paimon_search_score DESC LIMIT 1")
      val countOnly = spark.sql(s"SELECT count(*) FROM $constant")
      assert(scoresOnly.queryExecution.sparkPlan.collect {
        case search: LateralVectorSearchExec => search.vectorSearchOutput.map(_.name).toSet
      } == Seq(Set("_ROW_ID", "__paimon_search_score")))
      assert(orderedIds.queryExecution.sparkPlan.collect {
        case search: LateralVectorSearchExec => search.vectorSearchOutput.map(_.name).toSet
      } == Seq(Set("id", "__paimon_search_score")))
      assert(orderedIds.collect().map(_.getInt(0)).toList == List(1))
      assert(countOnly.queryExecution.sparkPlan.collect {
        case search: LateralVectorSearchExec => search.vectorSearchOutput
      } == Seq(Seq.empty))
      assert(countOnly.head().getLong(0) == 2L)
      assert(spark.sql(s"SELECT count(*) FROM $constant WHERE id = 2").head().getLong(0) == 1L)
      assert(
        spark
          .sql("""
                 |SELECT id FROM vector_search(
                 |  'range_partitioned', 'v', array(0.0F, 0.0F), 0, map('max_distance', -1.0D))
                 |""".stripMargin)
          .collect()
          .isEmpty)
      val failed = intercept[SparkException] {
        spark
          .sql("""
                 |SELECT id FROM vector_search('range_partitioned', 'v',
                 |  array(CAST('NaN' AS FLOAT), 0.0F), 0, map('max_distance', 1.0D))
                 |""".stripMargin)
          .collect()
      }
      assert(failed.getMessage.contains("Query vector values must be finite"))

      val lateralWithIdAlias =
        """
          |FROM VALUES (2, array(0.0F, 0.0F)) AS q(query_id, query_vector),
          |LATERAL (
          | SELECT id AS rid FROM vector_search('range_partitioned', 'v',
          |   q.query_vector, 0, map('max_distance', 1.0D))
          |) r
          |""".stripMargin
      val filteredCount = spark.sql(s"SELECT count(*) $lateralWithIdAlias WHERE r.rid = 2")
      assert(filteredCount.head().getLong(0) == 1L)
      assert(filteredCount.queryExecution.optimizedPlan.collect {
        case search: LateralVectorSearch => search.vectorSearchOutput
      } == Seq(Seq.empty))
      assert(
        spark
          .sql(s"SELECT r.rid $lateralWithIdAlias WHERE r.rid = 2")
          .collect()
          .map(_.getInt(0))
          .toList == List(2))
      val residualCount = spark.sql(s"SELECT count(*) $lateralWithIdAlias WHERE r.rid = q.query_id")
      assert(residualCount.head().getLong(0) == 1L)
      assert(residualCount.queryExecution.optimizedPlan.collect {
        case search: LateralVectorSearch => search.vectorSearchOutput.map(_.name)
      } == Seq(Seq("id")))

      val tableCount = "(SELECT count(*) FROM range_partitioned)"
      assert(spark.sql(s"SELECT _ROW_ID FROM $constant WHERE $tableCount = 0").collect().isEmpty)
      assert(
        spark
          .sql(s"SELECT id FROM $constant WHERE $tableCount = 3")
          .collect()
          .map(_.getInt(0))
          .toSet == Set(1, 2))
    }
  }

  Seq("populated", "all-null").foreach {
    indexState =>
      test(s"range search reads cosine indexed and raw partitions after $indexState index build") {
        withTable("range_cosine") {
          spark.sql("""
                      |CREATE TABLE range_cosine (id INT, v ARRAY<FLOAT>, part INT)
                      |PARTITIONED BY (part)
                      |TBLPROPERTIES ('bucket' = '-1', 'row-tracking.enabled' = 'true',
                      |               'data-evolution.enabled' = 'true',
                      |               'ivf-flat.metric' = 'cosine')
                      |""".stripMargin)
          val indexedValue = if (indexState == "populated") "array(0.1F, 0.0F)" else "NULL"
          spark.sql(s"INSERT INTO range_cosine VALUES (1, $indexedValue, 1)")
          spark.sql(
            """
              |CALL sys.create_global_index(
              |  table => 'range_cosine', index_column => 'v', index_type => 'ivf-flat',
              |  options => 'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=cosine,ivf-flat.centroid.nlist=1')
              |""".stripMargin)
          spark.sql("INSERT INTO range_cosine VALUES (2, array(0.1F, 0.0F), 2)")
          val search = """
                         |SELECT id, __paimon_search_score FROM vector_search(
                         |  'range_cosine', 'v', array(1.0F, 0.0F), 0, map('max_distance', 0.25D))
                         |""".stripMargin
          val hits = spark.sql(search).collect().map(row => (row.getInt(0), row.getFloat(1))).toSet
          val expected = if (indexState == "populated") Set((1, 1f), (2, 1f)) else Set((2, 1f))
          assert(hits == expected)
          val filteredDf = spark.sql(s"$search WHERE part = 2")
          assert(filteredDf.rdd.getNumPartitions == 1)
          assert(
            filteredDf.collect().map(row => (row.getInt(0), row.getFloat(1))).toList == List(
              (2, 1f)))
        }
      }
  }

  test("vector_search validates the limit and requires distance bounds for zero") {
    withTable("range_options") {
      spark.sql("""
                  |CREATE TABLE range_options (v ARRAY<FLOAT>)
                  |TBLPROPERTIES ('bucket' = '-1', 'row-tracking.enabled' = 'true',
                  |               'data-evolution.enabled' = 'true')
                  |""".stripMargin)
      val missingBounds = "requires min_distance or max_distance"
      Seq(
        "CAST(NULL AS INT)" -> "Limit cannot be null",
        "0" -> missingBounds,
        "0, map()" -> missingBounds,
        "0, 'ivf.nprobe=1'" -> missingBounds,
        "-1" -> "non-negative",
        "-1, map('max_distance', 1.0D)" -> "non-negative",
        "-4294967296L, 'max_distance=1'" -> "non-negative",
        "4294967296L, 'max_distance=1'" -> "no greater than",
        "0, map('max_distance', 'NaN')" -> "max_distance must be a finite number",
        "0, 'min_distance=Infinity'" -> "min_distance must be a finite number",
        "0, map('max_distance', CAST(NULL AS DOUBLE))" -> "cannot be null",
        "0, map('min_distance', 2.0D, 'max_distance', 1.0D)" -> "must not exceed"
      ).foreach {
        case (arguments, expected) =>
          val standalone =
            s"SELECT * FROM vector_search('range_options', 'v', array(0.0F), $arguments)"
          val lateral =
            s"""SELECT * FROM VALUES (array(0.0F)) AS q(qv),
               |LATERAL (SELECT * FROM vector_search('range_options', 'v', q.qv, $arguments)) r
               |""".stripMargin
          Seq(standalone, lateral).foreach {
            sql =>
              val error =
                intercept[IllegalArgumentException](spark.sql(sql).queryExecution.analyzed)
              assert(error.getMessage.contains(expected), sql)
          }
      }
    }
  }

  test("range search rejects automatic read protection tags") {
    withTable("range_protected") {
      spark.sql("""
                  |CREATE TABLE range_protected (id INT, v ARRAY<FLOAT>)
                  |TBLPROPERTIES ('bucket' = '-1', 'row-tracking.enabled' = 'true',
                  |               'data-evolution.enabled' = 'true',
                  |               'scan.plan-auto-tag-for-read.time-retained' = '1 h')
                  |""".stripMargin)
      val error = intercept[IllegalArgumentException] {
        spark
          .sql("""
                 |SELECT id FROM vector_search(
                 |  'range_protected', 'v', array(0.0F, 0.0F), 0, map('max_distance', 1.0D))
                 |""".stripMargin)
          .collect()
      }
      assert(error.getMessage.contains("scan.plan-auto-tag-for-read.time-retained"))
    }
  }

  test("standalone range search distributes reference tasks") {
    withTable("range_parallel") {
      spark.sql("""
                  |CREATE TABLE range_parallel (id BIGINT, v ARRAY<FLOAT>)
                  |TBLPROPERTIES ('bucket' = '-1', 'row-tracking.enabled' = 'true',
                  |               'data-evolution.enabled' = 'true')
                  |""".stripMargin)
      spark.sql("""
                  |INSERT INTO range_parallel
                  |SELECT id, array(IF(id IN (0, 262144), 0.0F, 2.0F), 0.0F)
                  |FROM range(262145)
                  |""".stripMargin)
      val matches =
        spark.sql("""
                    |SELECT id FROM vector_search(
                    |  'range_parallel', 'v', array(0.0F, 0.0F), 0, map('max_distance', 1.0D))
                    |""".stripMargin)
      assert(matches.rdd.getNumPartitions > 1)
      assert(matches.collect().map(_.getLong(0)).toSet == Set(0L, 262144L))
      assert(
        spark
          .sql("""
                 |SELECT id FROM vector_search(
                 |  'range_parallel', 'v', array(0.0F, 0.0F), 0, map('max_distance', 4.0D))
                 |LIMIT 1
                 |""".stripMargin)
          .collect()
          .length == 1)
    }
  }

  test("standalone range search supports DataFrame and temporary-view self-joins") {
    withTable("range_self_join") {
      withTempView("range_hits_view") {
        spark.sql("""
                    |CREATE TABLE range_self_join (id INT, v ARRAY<FLOAT>)
                    |TBLPROPERTIES ('bucket' = '-1', 'row-tracking.enabled' = 'true',
                    |               'data-evolution.enabled' = 'true')
                    |""".stripMargin)
        spark.sql("""
                    |INSERT INTO range_self_join VALUES
                    |  (1, array(0.0F, 0.0F)),
                    |  (2, array(1.0F, 0.0F)),
                    |  (3, array(3.0F, 0.0F))
                    |""".stripMargin)

        val df =
          spark.sql("""
                      |SELECT id, __paimon_search_score AS score
                      |FROM vector_search(
                      |  'range_self_join', 'v', array(0.0F, 0.0F), 0, map('max_distance', 1.0D))
                      |""".stripMargin)
        val dfJoined = df
          .as("a")
          .join(df.as("b"), col("a.id") === col("b.id"))
          .select(col("a.id"), col("a.score"), col("b.score"))
          .collect()
        assert(
          dfJoined.map(row => (row.getInt(0), row.getFloat(1), row.getFloat(2))).toSet ==
            Set((1, 1f, 1f), (2, 0.5f, 0.5f)))

        spark.sql("""
                    |CREATE TEMP VIEW range_hits_view AS
                    |SELECT id, __paimon_search_score AS score
                    |FROM vector_search(
                    |  'range_self_join', 'v', array(0.0F, 0.0F), 0, map('max_distance', 1.0D))
                    |""".stripMargin)
        val viewJoined = spark
          .sql("""
                 |SELECT a.id, b.id, a.score, b.score
                 |FROM range_hits_view a
                 |JOIN range_hits_view b ON a.id < b.id
                 |""".stripMargin)
          .collect()
        assert(
          viewJoined
            .map(row => (row.getInt(0), row.getInt(1), row.getFloat(2), row.getFloat(3)))
            .toList ==
            List((1, 2, 1f, 0.5f)))
      }
    }
  }

  test("lateral range search evaluates residual score predicates and prunes unused columns") {
    withTable("range_score_filter") {
      spark.sql("""
                  |CREATE TABLE range_score_filter (id INT, payload STRING, v ARRAY<FLOAT>)
                  |TBLPROPERTIES ('bucket' = '-1', 'row-tracking.enabled' = 'true',
                  |               'data-evolution.enabled' = 'true')
                  |""".stripMargin)
      spark.sql("""
                  |INSERT INTO range_score_filter VALUES
                  |  (1, 'a', array(0.0F, 0.0F)),
                  |  (2, 'b', array(0.5F, 0.0F)),
                  |  (3, 'c', array(1.0F, 0.0F))
                  |""".stripMargin)

      val querySql =
        """
          |FROM VALUES (10, array(0.0F, 0.0F)), (20, array(1.0F, 0.0F)) AS q(query_id, qv),
          |LATERAL (
          |  SELECT id
          |  FROM vector_search('range_score_filter', 'v', q.qv, 0, map('max_distance', 1.0D))
          |  WHERE payload <> 'a' AND __paimon_search_score >= 0.75F
          |) r
          |""".stripMargin

      val df = spark.sql(s"SELECT q.query_id, r.id $querySql")
      assert(df.queryExecution.optimizedPlan.collect {
        case search: LateralVectorSearch => search.vectorSearchOutput.map(_.name).toSet
      } == Seq(Set("id", "__paimon_search_score")))
      assert(
        df.collect().map(row => (row.getInt(0), row.getInt(1))).toSet ==
          Set((10, 2), (20, 2), (20, 3)))

      val starDf = spark.sql(s"SELECT * $querySql")
      assert(starDf.schema.fieldNames.toSeq == Seq("query_id", "qv", "id"))
      assert(starDf.collect().length == 3)

      val countDf = spark.sql(s"SELECT count(*) $querySql")
      assert(countDf.queryExecution.optimizedPlan.collect {
        case search: LateralVectorSearch => search.vectorSearchOutput.map(_.name).toSet
      } == Seq(Set("__paimon_search_score")))
      assert(countDf.head().getLong(0) == 3L)

      val aliased = spark.sql("""
                                |SELECT q.id, r.id
                                |FROM VALUES (10, array(0.0F, 0.0F), 0.9F),
                                |            (20, array(0.0F, 0.0F), 0.75F) AS q(id, v, threshold),
                                |LATERAL (
                                |  SELECT x.id
                                |  FROM vector_search(
                                |    'range_score_filter', 'v', q.v, 0, 'max_distance=1.0') AS x
                                |  WHERE x.__paimon_search_score >= q.threshold
                                |) r
                                |""".stripMargin)
      assert(
        aliased.collect().map(row => (row.getInt(0), row.getInt(1))).sorted.toList ==
          List((10, 1), (20, 1), (20, 2)))

      withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
        val computed = spark.sql("""
                                   |SELECT r.quotient
                                   |FROM VALUES (array(0.0F, 0.0F)) AS q(qv),
                                   |LATERAL (
                                   |  SELECT 10 DIV (id - 1) AS quotient
                                   |  FROM vector_search(
                                   |    'range_score_filter', 'v', q.qv, 0, 'max_distance=1.0')
                                   |  WHERE __paimon_search_score < 0.9F
                                   |) r
                                   |""".stripMargin)
        assert(computed.collect().map(_.getLong(0)).sorted.toList == List(5L, 10L))
      }
    }
  }

  test("distance-bounded searches read BLOBs in the same format as a table scan") {
    withTable("range_blob") {
      spark.sql("""
                  |CREATE TABLE range_blob (v ARRAY<FLOAT>, payload BINARY)
                  |TBLPROPERTIES ('bucket' = '-1', 'row-tracking.enabled' = 'true',
                  |               'data-evolution.enabled' = 'true', 'blob-field' = 'payload')
                  |""".stripMargin)
      spark.sql("INSERT INTO range_blob VALUES (array(0.0F, 0.0F), X'5945')")

      def payload(query: String): Array[Byte] = {
        val Array(row) = spark.sql(query).collect()
        row.getAs[Array[Byte]](0)
      }

      Seq(true, false).foreach {
        asDescriptor =>
          spark.sql(
            s"ALTER TABLE range_blob SET TBLPROPERTIES ('blob-as-descriptor' = '$asDescriptor')")
          val expected = payload("SELECT payload FROM range_blob")
          if (asDescriptor) {
            assert(BlobDescriptor.deserialize(expected).length() == 2)
          } else {
            assert(expected.sameElements(Array[Byte](0x59, 0x45)))
          }

          // Search options must not change the format used by the table reader.
          for {
            k <- Seq(0, 1)
            options <- Seq(
              "max_distance=1.0",
              s"max_distance=1.0;blob-as-descriptor=${!asDescriptor}")
          } {
            def search(vector: String): String =
              s"SELECT payload FROM vector_search('range_blob', 'v', $vector, $k, '$options')"
            val standalone = search("array(0.0F, 0.0F)")
            val lateral =
              s"""
                 |SELECT r.payload FROM VALUES (array(0.0F, 0.0F)) AS q(v),
                 |LATERAL (${search("q.v")}) r
                 |""".stripMargin
            Seq(standalone, lateral).foreach {
              query => assert(payload(query).sameElements(expected), query)
            }
          }
      }
    }
  }

  test("distance-bounded searches apply Spark's microsecond timestamp filters before ranking") {
    withTable("range_ts") {
      val schema = Schema
        .newBuilder()
        .column("id", DataTypes.INT())
        .column("ts", DataTypes.TIMESTAMP(9))
        .column("v", DataTypes.ARRAY(DataTypes.FLOAT()))
        .option("bucket", "-1")
        .option("row-tracking.enabled", "true")
        .option("data-evolution.enabled", "true")
        .option("ivf-flat.metric", "l2")
        .build()
      paimonCatalog.createTable(Identifier.create(dbName0, "range_ts"), schema, false)

      // Write through Paimon to retain the nanoseconds Spark truncates when reading row 1.
      def row(id: Int, ts: Timestamp, x: Float): GenericRow =
        GenericRow.of(Int.box(id), ts, new GenericArray(Array(x, 0.0f)))

      val builder = loadTable("range_ts").newBatchWriteBuilder()
      val write = builder.newWrite()
      val commit = builder.newCommit()
      try {
        write.write(row(1, Timestamp.fromEpochMillis(123, 456789), 0.0f))
        write.write(row(2, Timestamp.fromEpochMillis(0), 0.5f))
        commit.commit(write.prepareCommit())
      } finally {
        write.close()
        commit.close()
      }

      val Array(probe) =
        spark.sql("SELECT CAST(ts AS STRING), typeof(ts) FROM range_ts WHERE id = 1").collect()
      assert(probe.getString(0).endsWith(".123456"))
      val literal =
        s"${probe.getString(1).toUpperCase(java.util.Locale.ROOT)} '${probe.getString(0)}'"
      val bounds = "map('max_distance', '1.0')"
      // For <>, the nearest row must be excluded before k = 1 selects the other row.
      for {
        k <- Seq(0, 1)
        (op, expected) <- Seq("=" -> 1, "<>" -> 2)
      } {
        val filter = s"ts $op $literal"
        def search(vector: String): String =
          s"SELECT id FROM vector_search('range_ts', 'v', $vector, $k, $bounds) WHERE $filter"
        val standalone = search("array(0.0F, 0.0F)")
        val lateral =
          s"""
             |SELECT r.id FROM VALUES (array(0.0F, 0.0F)) AS q(v),
             |LATERAL (${search("q.v")}) r
             |""".stripMargin
        Seq(standalone, lateral).foreach {
          query =>
            assert(spark.sql(query).collect().map(_.getInt(0)).toList == List(expected), query)
        }
      }
    }
  }

  test("vector_search supports range-constrained top-k in standalone and lateral queries") {
    withTable("range_topk", "non_de_table") {
      spark.sql("""
                  |CREATE TABLE range_topk (id INT, tag STRING, v ARRAY<FLOAT>)
                  |TBLPROPERTIES (
                  |  'bucket' = '-1',
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true',
                  |  'ivf-flat.metric' = 'l2',
                  |  'vector-search.lateral-join.batch-size' = '2')
                  |""".stripMargin)
      spark.sql("""
                  |INSERT INTO range_topk VALUES
                  |  (1, 'keep', array(0.0F, 0.0F)),
                  |  (2, 'keep', array(0.5F, 0.0F)),
                  |  (3, 'drop', array(0.5F, 0.0F)),
                  |  (4, 'keep', array(1.0F, 0.0F)),
                  |  (5, 'keep', array(2.0F, 0.0F))
                  |""".stripMargin)
      spark
        .sql("""
               |CALL sys.create_global_index(
               |  table => 'range_topk', index_column => 'v', index_type => 'ivf-flat',
               |  options => 'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=1')
               |""".stripMargin)
        .collect()
      // Unindexed row at distance 0.25 with larger row ID than row 2.
      spark.sql("INSERT INTO range_topk VALUES (6, 'keep', array(0.0F, 0.5F))")

      // Exclude exact match (distance 0.0 < 0.25) and row 5 (distance 4.0 > 1.0);
      // tie at distance 0.25 (rows 2, 3, 6) prefers smaller row IDs (2, 3) when k = 2.
      val standalone = spark
        .sql("""
               |SELECT id, __paimon_search_score
               |FROM vector_search(
               |  'range_topk', 'v', array(0.0F, 0.0F), 2,
               |  map('min_distance', '0.25', 'max_distance', '1.0'))
               |ORDER BY __paimon_search_score DESC, id ASC
               |""".stripMargin)
        .collect()
      assert(
        standalone.map(row => (row.getInt(0), row.getFloat(1))).toList ==
          List((2, 0.8f), (3, 0.8f)))

      // Predicate pushdown runs before top-k selection, so dropping row 3 promotes row 6 into top-2.
      val filteredStandalone = spark
        .sql("""
               |SELECT id
               |FROM vector_search(
               |  'range_topk', 'v', array(0.0F, 0.0F), 2,
               |  'min_distance=0.25;max_distance=1.0')
               |WHERE tag = 'keep'
               |ORDER BY __paimon_search_score DESC, id ASC
               |""".stripMargin)
        .collect()
      assert(filteredStandalone.map(_.getInt(0)).toList == List(2, 6))

      val metaOnly = spark
        .sql("""
               |SELECT _ROW_ID, __paimon_search_score
               |FROM vector_search(
               |  'range_topk', 'v', CAST(array(0.0D, 0.0D) AS ARRAY<FLOAT>), 1,
               |  map('min_distance', '1.0', 'max_distance', '1.0'))
               |""".stripMargin)
        .collect()
      assert(metaOnly.map(row => (row.getLong(0), row.getFloat(1))).toList == List((3L, 0.5f)))

      val queries = """
                      |(SELECT /*+ REPARTITION(2) */ * FROM VALUES
                      |  (10, array(0.0F, 0.0F)),
                      |  (20, array(1.0F, 0.0F)),
                      |  (30, cast(NULL AS ARRAY<FLOAT>)),
                      |  (40, array(10.0F, 0.0F))
                      |AS input(query_id, qv)) q
                      |""".stripMargin
      val lateral = spark
        .sql(s"""
                |SELECT q.query_id, r.id, r.__paimon_search_score
                |FROM $queries,
                |LATERAL (
                |  SELECT x.id, x.__paimon_search_score
                |  FROM vector_search(
                |    'range_topk', 'v', q.qv, 2,
                |    map('min_distance', '0.25', 'max_distance', '1.0')) x
                |  WHERE x.tag = 'keep'
                |) r
                |""".stripMargin)
        .collect()
      assert(
        lateral.map(row => (row.getInt(0), row.getInt(1), row.getFloat(2))).toSet ==
          Set((10, 2, 0.8f), (10, 6, 0.8f), (20, 2, 0.8f), (20, 1, 0.5f)))

      val lateralMeta = spark
        .sql(s"""
                |SELECT q.query_id, r._ROW_ID
                |FROM $queries,
                |LATERAL (
                |  SELECT x._ROW_ID
                |  FROM vector_search(
                |    'range_topk', 'v', q.qv, 1,
                |    map('min_distance', '1.0', 'max_distance', '1.0')) x
                |) r
                |""".stripMargin)
        .collect()
      assert(
        lateralMeta.map(row => (row.getInt(0), row.getLong(1))).toSet ==
          Set((10, 3L), (20, 0L)))

      Seq(
        "map('max_distance', 'abc')" -> "max_distance must be a finite number",
        "map('max_distance', 'NaN')" -> "max_distance must be a finite number",
        "map('min_distance', 'Infinity')" -> "min_distance must be a finite number",
        "map('min_distance', '2.0', 'max_distance', '1.0')" -> "must not exceed"
      ).foreach {
        case (opts, expected) =>
          val err = intercept[IllegalArgumentException] {
            spark
              .sql(s"SELECT id FROM vector_search('range_topk', 'v', array(0.0F, 0.0F), 2, $opts)")
              .collect()
          }
          assert(err.getMessage.contains(expected))
      }

      spark.sql("CREATE TABLE non_de_table (id INT, v ARRAY<FLOAT>)")
      Seq(0, 2).foreach {
        k =>
          val matrixErr = intercept[UnsupportedOperationException] {
            spark
              .sql(s"""
                      |SELECT id FROM vector_search(
                      |  'range_topk', 'v', array(array(0.0F, 0.0F)), $k,
                      |  map('max_distance', '1.0'))
                      |""".stripMargin)
              .collect()
          }
          assert(matrixErr.getMessage.contains("single query vector"))

          val deErr = intercept[IllegalArgumentException] {
            spark
              .sql(s"""
                      |SELECT id FROM vector_search(
                      |  'non_de_table', 'v', array(0.0F, 0.0F), $k,
                      |  map('max_distance', '1.0'))
                      |""".stripMargin)
              .collect()
          }
          assert(deErr.getMessage.contains("Data Evolution"))
      }
    }
  }

  test("distributed standalone range-constrained top-k matches the local search") {
    withTable("range_topk_dist") {
      spark.sql("""
                  |CREATE TABLE range_topk_dist (id INT, tag STRING, v ARRAY<FLOAT>)
                  |TBLPROPERTIES (
                  |  'bucket' = '-1',
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true',
                  |  'ivf-flat.metric' = 'l2')
                  |""".stripMargin)
      // Row IDs 0-4 are indexed. Row IDs 5-7 are appended afterwards and scanned raw, so the
      // plan has at least two range tasks and the hits below span both of them.
      spark.sql("""
                  |INSERT INTO range_topk_dist VALUES
                  |  (1, 'keep', array(0.0F, 0.0F)),
                  |  (2, 'drop', array(0.5F, 0.0F)),
                  |  (3, 'keep', array(0.7F, 0.0F)),
                  |  (4, 'keep', array(1.0F, 0.0F)),
                  |  (5, 'keep', array(2.0F, 0.0F))
                  |""".stripMargin)
      spark
        .sql("""
               |CALL sys.create_global_index(
               |  table => 'range_topk_dist', index_column => 'v', index_type => 'ivf-flat',
               |  options => 'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=1')
               |""".stripMargin)
        .collect()
      def plannedTasks: Int = loadTable("range_topk_dist")
        .newVectorSearchBuilder()
        .withVectorColumn("v")
        .newVectorRangeRead(VectorDistanceRange.closed(0.25, 1.0))
        .plan()
        .size()

      def search(k: Int, where: String): Seq[(Int, Long, Float)] =
        spark
          .sql(s"""
                  |SELECT id, _ROW_ID, __paimon_search_score
                  |FROM vector_search(
                  |  'range_topk_dist', 'v', array(0.0F, 0.0F), $k,
                  |  map('min_distance', '0.25', 'max_distance', '1.0'))
                  |$where
                  |ORDER BY __paimon_search_score DESC, _ROW_ID ASC
                  |""".stripMargin)
          .collect()
          .map(row => (row.getInt(0), row.getLong(1), row.getFloat(2)))
          .toSeq

      def setDistributed(enabled: Boolean): Unit =
        spark.sql(
          "ALTER TABLE range_topk_dist SET TBLPROPERTIES " +
            s"('vector-search.distribute.enabled' = '$enabled')")

      // With only the indexed rows the plan has a single task, which stays on the driver.
      assert(plannedTasks == 1)
      setDistributed(true)
      val (single, singleStages) = runAndCollectStages(search(5, ""))
      assert(single.map(_._1).toList == List(2, 3, 4))
      assert(rangeSearchStages(singleStages).isEmpty)
      setDistributed(false)

      spark.sql("""
                  |INSERT INTO range_topk_dist VALUES
                  |  (6, 'keep', array(0.0F, 0.5F)),
                  |  (7, 'keep', array(0.0F, 1.0F)),
                  |  (8, 'keep', array(0.0F, 0.1F))
                  |""".stripMargin)
      val tasks = plannedTasks
      assert(tasks >= 2)

      // Squared L2 distances from the origin, and score = 1 / (1 + distance):
      //   row 1 (id 2, drop) 0.25 and row 5 (id 6) 0.25 tie at the lower endpoint across tasks;
      //   row 2 (id 3) 0.49; row 3 (id 4) and row 6 (id 7) 1.0 tie at the upper endpoint;
      //   ids 1 and 8 fall below the range and id 5 above it.
      val cases = Seq(
        (1, "", List(2)),
        (3, "", List(2, 6, 3)),
        (4, "", List(2, 6, 3, 4)),
        (10, "", List(2, 6, 3, 4, 7)),
        (1, "WHERE tag = 'keep'", List(6)),
        (3, "WHERE tag = 'keep'", List(6, 3, 4))
      )

      val (local, localStages) = runAndCollectStages(cases.map { case (k, w, _) => search(k, w) })
      assert(rangeSearchStages(localStages).isEmpty)
      cases.zip(local).foreach {
        case ((k, where, expected), rows) =>
          assert(rows.map(_._1).toList == expected, s"k=$k $where")
      }

      setDistributed(true)
      val (distributed, distributedStages) =
        runAndCollectStages(cases.map { case (k, w, _) => search(k, w) })
      val searchStages = rangeSearchStages(distributedStages)
      assert(searchStages.nonEmpty)
      assert(searchStages.forall(_.numTasks == tasks))
      assert(distributed == local)
    }
  }

  private def createPrimaryKeyVectors(): Unit = {
    spark.sql("""
                |CREATE TABLE range_pk (id INT, tag STRING, v ARRAY<FLOAT>, pt INT)
                |PARTITIONED BY (pt)
                |TBLPROPERTIES (
                |  'primary-key' = 'id,pt',
                |  'bucket' = '2',
                |  'deletion-vectors.enabled' = 'true',
                |  'vector-field' = 'v',
                |  'field.v.vector-dim' = '2',
                |  'global-index.ivf-flat.index-columns' = 'v',
                |  'ivf-flat.distance.metric' = 'l2',
                |  'ivf-flat.nlist' = '1',
                |  'vector-search.lateral-join.batch-size' = '2')
                |""".stripMargin)
  }

  test("primary-key range search streams live positions and ranks after filtering") {
    withTable("range_pk") {
      createPrimaryKeyVectors()
      spark.sql("""
                  |INSERT INTO range_pk VALUES
                  |  (0, 'keep', array(0.0F, 0.0F), 0),
                  |  (1, 'drop', array(1.0F, 0.0F), 0),
                  |  (2, 'keep', array(2.0F, 0.0F), 1),
                  |  (3, 'keep', array(3.0F, 0.0F), 1),
                  |  (4, 'keep', array(1.0F, 0.0F), 0),
                  |  (5, 'keep', array(1.0F, 0.0F), 1)
                  |""".stripMargin)
      val snapshot = loadTable("range_pk").latestSnapshot().get().id()
      spark.sql("INSERT INTO range_pk VALUES (4, 'keep', array(4.0F, 0.0F), 0)")
      spark.sql("DELETE FROM range_pk WHERE id = 5")

      def search(k: Int, options: String = ""): String =
        s"vector_search('range_pk', 'v', array(0.0F, 0.0F), $k, " +
          s"'min_distance=1;max_distance=9$options')"

      val expected = List((1, 0.5f), (2, 0.2f), (3, 0.1f))
      assert(
        spark.sql(s"SELECT id FROM ${search(0)} WHERE pt = 0 AND tag = 'keep'").collect().isEmpty)

      for (k <- Seq(0, 2)) {
        val count = if (k == 0) 3 else k
        assert(spark.sql(s"SELECT count(*) FROM ${search(k)}").head().getLong(0) == count)
        val projected = spark
          .sql(s"SELECT id, _ROW_ID, __paimon_search_score FROM ${search(k)}")
          .collect()
        assert(
          projected.map(r => (r.getInt(0), r.getFloat(2))).sorted.toList == expected.take(count))
        val metadata =
          spark.sql(s"SELECT _ROW_ID, __paimon_search_score FROM ${search(k)}").collect()
        assert(
          metadata.map(r => (r.getLong(0), r.getFloat(1))).sorted.toList ==
            projected.map(r => (r.getLong(1), r.getFloat(2))).sorted.toList)
        val filtered = spark.sql(s"SELECT id FROM ${search(k)} WHERE tag = 'keep'").collect()
        assert(filtered.map(_.getInt(0)).sorted.toList == List(2, 3))
        val historical = search(k, s";scan.snapshot-id=$snapshot")
        val old = spark.sql(s"SELECT id FROM $historical WHERE tag = 'keep'").collect()
        val ids = if (k == 0) List(2, 3, 4, 5) else List(4, 5)
        assert(old.map(_.getInt(0)).sorted.toList == ids)
      }
    }
  }

  test("primary-key range search requires a configured vector index") {
    withTable("pk_no_index") {
      spark.sql("""
                  |CREATE TABLE pk_no_index (id INT, v ARRAY<FLOAT>)
                  |TBLPROPERTIES (
                  |  'primary-key' = 'id', 'bucket' = '1',
                  |  'vector-field' = 'v', 'field.v.vector-dim' = '2')
                  |""".stripMargin)
      for (k <- Seq(0, 1)) {
        val error = intercept[IllegalArgumentException] {
          spark
            .sql(s"""
                    |SELECT id FROM vector_search(
                    |  'pk_no_index', 'v', array(0.0F, 0.0F), $k, 'max_distance=1')
                    |""".stripMargin)
            .collect()
        }
        assert(error.getMessage.contains("configured vector index"))
      }
    }
  }

  test("distributed primary-key range top-k preserves distances and physical tie breaks") {
    withTable("range_pk") {
      createPrimaryKeyVectors()
      // Both tiny squared distances score 1.0F. The nearer position is in the later partition.
      spark.sql("""
                  |INSERT INTO range_pk VALUES
                  |  (1, 'far', array(0.0002F, 0.0F), 0),
                  |  (4, 'tie', array(1.0F, 0.0F), 0),
                  |  (2, 'near', array(0.0001F, 0.0F), 1),
                  |  (3, 'tie', array(1.0F, 0.0F), 1)
                  |""".stripMargin)
      val tasks = loadTable("range_pk")
        .newVectorSearchBuilder()
        .withVectorColumn("v")
        .newVectorRangeRead(VectorDistanceRange.atMost(1))
        .plan()
        .size()
      assert(tasks > 2)

      def search(k: Int, bounds: String): List[(Int, Float)] =
        spark
          .sql(s"""
                  |SELECT id, __paimon_search_score
                  |FROM vector_search('range_pk', 'v', array(0.0F, 0.0F), $k, $bounds)
                  |""".stripMargin)
          .collect()
          .map(r => (r.getInt(0), r.getFloat(1)))
          .sorted
          .toList

      for (distributed <- Seq(false, true)) {
        spark.sql(
          s"ALTER TABLE range_pk SET TBLPROPERTIES ('vector-search.distribute.enabled' = '$distributed')")
        val (nearest, stages) = runAndCollectStages(search(1, "map('max_distance', '1')"))
        assert(nearest == List((2, 1.0f)))
        val searches = rangeSearchStages(stages)
        assert(searches.nonEmpty == distributed)
        assert(searches.forall(_.numTasks == tasks))
        assert(search(1, "'min_distance=1'") == List((4, 0.5f)))
        assert(search(3, "'max_distance=1'") == List((1, 1.0f), (2, 1.0f), (4, 0.5f)))
        assert(search(1, "'min_distance=2'").isEmpty)
      }
    }
  }

  test("lateral primary-key range search keeps each query's positions and scores") {
    withTable("range_pk") {
      createPrimaryKeyVectors()
      // Each file has a match at position zero. The two queries score the same rows differently.
      spark.sql("""
                  |INSERT INTO range_pk VALUES
                  |  (1, 'keep', array(1.0F, 0.0F), 0),
                  |  (2, 'keep', array(2.0F, 0.0F), 1),
                  |  (3, 'drop', array(0.0F, 0.0F), 2)
                  |""".stripMargin)

      def search(k: Int, columns: String) =
        spark
          .sql(s"""
                  |SELECT q.qid, r.*
                  |FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES
                  |  (10, array(0.0F, 0.0F)), (20, array(3.0F, 0.0F)),
                  |  (30, CAST(NULL AS ARRAY<FLOAT>)), (40, array(9.0F, 0.0F))
                  |AS input(qid, qv)) q,
                  |LATERAL (
                  |  SELECT $columns
                  |  FROM vector_search('range_pk', 'v', q.qv, $k, map('max_distance', '4'))
                  |  WHERE tag = 'keep'
                  |) r
                  |""".stripMargin)
          .collect()

      for (k <- Seq(0, 1, 2)) {
        val rows = search(k, "id, _ROW_ID, __paimon_search_score")
        val expected = List((10, 1, 0.5f), (10, 2, 0.2f), (20, 1, 0.2f), (20, 2, 0.5f))
          .filter(r => k != 1 || r._3 == 0.5f)
        assert(rows.forall(_.getLong(2) == 0L))
        assert(rows.map(r => (r.getInt(0), r.getInt(1), r.getFloat(3))).sorted.toList == expected)
        val meta = search(k, "_ROW_ID, __paimon_search_score")
        assert(meta.forall(_.getLong(1) == 0L))
        assert(
          meta.map(r => (r.getInt(0), r.getFloat(2))).sorted.toList ==
            expected.map(r => (r._1, r._3)).sorted)
      }
    }
  }

  test("distance-range searches obey the full-scan restriction for every projection") {
    withTable("range_partitioned") {
      spark.sql("""
                  |CREATE TABLE range_partitioned (id INT, v ARRAY<FLOAT>, pt INT)
                  |PARTITIONED BY (pt)
                  |TBLPROPERTIES (
                  |  'bucket' = '-1',
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true')
                  |""".stripMargin)
      spark.sql("""
                  |INSERT INTO range_partitioned VALUES
                  |  (1, array(0.5F, 0.0F), 1), (2, array(0.0F, 0.5F), 2)
                  |""".stripMargin)
      val bounds = "map('min_distance', '0.0', 'max_distance', '1.0')"
      val queries = Seq(0, 2).flatMap {
        k =>
          val search = s"vector_search('range_partitioned', 'v', array(0.0F, 0.0F), $k, $bounds)"
          Seq(
            s"SELECT id FROM $search",
            s"SELECT _ROW_ID FROM $search",
            s"""
               |SELECT q.qid, r.id
               |FROM VALUES (1, array(0.0F, 0.0F)) AS q(qid, qv),
               |LATERAL (
               |  SELECT id FROM vector_search('range_partitioned', 'v', q.qv, $k, $bounds)
               |) r
               |""".stripMargin
          )
      }
      queries.foreach(query => assert(spark.sql(query).collect().length == 2, query))
      withSparkSQLConf("spark.paimon.read.allow.fullScan" -> "false") {
        queries.foreach {
          query =>
            val error = intercept[Exception](spark.sql(query).collect())
            assert(
              messages(error).exists(_.contains("spark.paimon.read.allow.fullScan=true")),
              query)
        }
      }
    }
  }

  private def messages(error: Throwable): Seq[String] =
    Iterator
      .iterate(error)(_.getCause)
      .takeWhile(_ != null)
      .flatMap(e => Option(e.getMessage))
      .toSeq

  private def runAndCollectStages[T](f: => T): (T, Seq[StageInfo]) = {
    val stages = mutable.ArrayBuffer.empty[StageInfo]
    val listener = new SparkListener {
      override def onStageSubmitted(event: SparkListenerStageSubmitted): Unit =
        stages.synchronized(stages += event.stageInfo)
    }
    spark.sparkContext.addSparkListener(listener)
    try {
      val results = f
      Utils.waitUntilEventEmpty(spark)
      (results, stages.synchronized(stages.toList))
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
  }

  // Only the distributed range Top-K path parallelizes planned tasks in these queries.
  private def rangeSearchStages(stages: Seq[StageInfo]): Seq[StageInfo] =
    stages.filter(_.rddInfos.exists(_.name == "ParallelCollectionRDD"))
}
