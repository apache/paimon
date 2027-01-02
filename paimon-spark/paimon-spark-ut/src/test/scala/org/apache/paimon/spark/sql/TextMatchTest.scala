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

import org.apache.paimon.globalindex.DataEvolutionGlobalIndexScanner
import org.apache.paimon.predicate.{PredicateBuilder, TextMatch}
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.spark.catalyst.plans.logical.LateralVectorSearch
import org.apache.paimon.spark.execution.LateralVectorSearchExec

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.plans.logical.Filter
import org.apache.spark.sql.execution.FilterExec

class TextMatchTest extends PaimonSparkTestBase {

  private def ids(filter: String): Seq[Int] =
    sql(s"SELECT id FROM T WHERE $filter ORDER BY id").collect().map(_.getInt(0)).toSeq

  private def buildIndex(): Unit = {
    sql(
      "CALL sys.create_global_index(table => 'test.T', index_column => 'content', index_type => 'full-text')")
      .collect()
  }

  test("term filters preserve SQL results before and after incremental indexing") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, content STRING, category STRING)
            |TBLPROPERTIES (
            | 'row-tracking.enabled' = 'true',
            | 'data-evolution.enabled' = 'true',
            | 'deletion-vectors.enabled' = 'true')
            |""".stripMargin)
      sql("""
            |INSERT INTO T VALUES (1, 'timeout', 'a'), (2, 'retry', 'b'),
            | (3, 'TIMEOUT retries', 'a'), (4, 'timeoutx', 'b'), (5, NULL, 'b')
            |""".stripMargin)

      val any = "MATCH_ANY(content, 'timeout retry')"
      val all = "MATCH_ALL(content, 'timeout retry retry')"
      val table = loadTable("T")
      val predicates = new PredicateBuilder(table.rowType())
      if (org.apache.spark.SPARK_VERSION >= "3.3") {
        assert(
          getPaimonScan(s"SELECT id FROM T WHERE $any").pushedDataFilters
            .contains(predicates.matchAny(1, "timeout retry")))
        assert(
          getPaimonScan(s"SELECT id FROM T WHERE $all").pushedDataFilters
            .contains(predicates.matchAll(1, "timeout retry retry")))
      }

      assert(ids(any) == Seq(1, 2, 3))
      assert(ids(all) == Seq(3))
      buildIndex()
      assert(ids(any) == Seq(1, 2, 3))
      assert(ids(all) == Seq(3))
      assert(ids(s"NOT $any") == Seq(4))
      assert(ids(s"$any AND category = 'b'") == Seq(2))
      assert(ids(s"$all OR id = 5") == Seq(3, 5))
      assert(ids("MATCH_ANY(content, 'the')").isEmpty)
      assert(ids("MATCH_ALL(content, '')").isEmpty)
      assert(ids("content LIKE '%timeout%'") == Seq(1, 4))
      assert(
        sql(s"SELECT category, count(*) FROM T WHERE $any GROUP BY category")
          .collect()
          .toSet == Set(Row("a", 2L), Row("b", 1L)))
      assert(sql(s"SELECT $any, $all FROM T WHERE id = 5").collect().head == Row(null, null))

      sql("INSERT INTO T VALUES (6, 'retry timeout', 'c'), (7, 'other', 'c')")
      assert(ids(any) == Seq(1, 2, 3, 6))
      assert(ids(all) == Seq(3, 6))
      buildIndex()
      assert(ids(all) == Seq(3, 6))
      sql("DELETE FROM T WHERE id = 3")
      assert(ids(all) == Seq(6))
    }
  }

  test("bind column analysis to the expression and scan incompatible or missing ranges") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, content STRING)
            |TBLPROPERTIES (
            | 'row-tracking.enabled' = 'true',
            | 'data-evolution.enabled' = 'true',
            | 'global-index.query-in-reader.enabled' = 'true')
            |""".stripMargin)
      sql("INSERT INTO T VALUES (1, '服务超时'), (2, '正常')")
      buildIndex()
      val filter = "match_any(content, '超时 重试')"
      assert(ids(filter).isEmpty)
      sql(
        """ALTER TABLE T SET TBLPROPERTIES ('fields.content.index-options' = '{"tokenizer":"jieba"}')""")
      sql("INSERT INTO T VALUES (3, '服务重试'), (4, '正常')")
      assert(ids(filter) == Seq(1, 3))
      buildIndex()
      assert(ids(filter) == Seq(1, 3))
      sql(
        "CALL sys.create_global_index(table => 'test.T', index_column => 'content', index_type => 'btree')")
        .collect()
      assert(ids(filter) == Seq(1, 3))
      assert(
        sql("SELECT match_any(body, '超时') FROM (SELECT content AS body FROM T WHERE id = 1)")
          .collect()
          .head == Row(true))
      val table = loadTable("T")
      val options = TextMatch.options(table.coreOptions(), "content")
      val predicate = new PredicateBuilder(table.rowType()).textMatch(1, "超时 重试", false, options)
      if (org.apache.spark.SPARK_VERSION >= "3.3") {
        assert(
          getPaimonScan(s"SELECT id FROM T WHERE $filter").pushedDataFilters.contains(predicate))
      }
      val scanner = DataEvolutionGlobalIndexScanner.create(table, null, predicate).get()
      try {
        val evaluation = scanner.scanWithCoverage(predicate).get()
        val hits = evaluation.result().results()
        assert(hits.getLongCardinality == 1 && hits.contains(2L))
        val gaps = scanner.unindexedRowsForEvaluation(evaluation).results()
        assert(gaps.getLongCardinality == 2 && gaps.contains(0L) && gaps.contains(1L))
      } finally {
        scanner.close()
      }
    }
  }

  test("views, repeated CTE references and subqueries retain the source column tokenizer") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, content STRING)
            |TBLPROPERTIES (
            | 'row-tracking.enabled' = 'true',
            | 'data-evolution.enabled' = 'true',
            | 'fields.content.index-options' = '{"tokenizer":"jieba"}')
            |""".stripMargin)
      sql("INSERT INTO T VALUES (1, '服务超时'), (2, '正常')")
      buildIndex()
      sql("CREATE TEMP VIEW match_view AS SELECT * FROM T")
      try {
        assert(
          sql("SELECT id FROM match_view WHERE match_any(content, '超时')")
            .collect()
            .toSeq == Seq(Row(1)))
      } finally {
        sql("DROP VIEW match_view")
      }
      assert(sql("""
                   |WITH v AS (SELECT id, content AS body FROM T)
                   |SELECT a.id FROM v a JOIN v b ON a.id = b.id
                   |WHERE match_all(b.body, '超时')
                   |""".stripMargin).collect().toSeq == Seq(Row(1)))
      assert(ids("""EXISTS (SELECT 1 FROM VALUES ('超时') q(term)
                   |WHERE match_any(T.content, q.term))""".stripMargin) == Seq(1))
      assert(sql("""
                   |WITH v AS (SELECT * FROM T)
                   |SELECT id FROM v WHERE id IN
                   | (SELECT id FROM v WHERE match_all(content, '超时'))
                   |""".stripMargin).collect().toSeq == Seq(Row(1)))
      assert(ids("match_any(upper(content), '超时')").isEmpty)
    }
  }

  test("union output uses the default tokenizer and each branch retains its own binding") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, content STRING)
            |TBLPROPERTIES ('fields.content.index-options' = '{"tokenizer":"jieba"}')
            |""".stripMargin)
      sql("INSERT INTO T VALUES (1, '服务超时')")
      val fromTable = "SELECT id, content FROM T"
      val fromLiteral = "SELECT 2 AS id, '服务超时' AS content"
      Seq(s"$fromTable UNION ALL $fromLiteral", s"$fromLiteral UNION ALL $fromTable").foreach {
        union =>
          assert(
            sql(s"SELECT id, match_any(body, '超时') FROM (SELECT id, content AS body FROM ($union))")
              .collect()
              .toSet == Set(Row(1, false), Row(2, false)))
      }
      assert(
        sql(s"$fromTable WHERE match_any(content, '超时') UNION ALL $fromLiteral")
          .collect()
          .toSet == Set(Row(1, "服务超时"), Row(2, "服务超时")))
    }
  }

  test("CHAR read padding retains the source tokenizer before and after indexing") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, content CHAR(8), body VARCHAR(8))
            |TBLPROPERTIES (
            | 'row-tracking.enabled' = 'true',
            | 'data-evolution.enabled' = 'true',
            | 'fields.content.index-options' = '{"tokenizer":"jieba"}',
            | 'fields.body.index-options' = '{"tokenizer":"jieba"}')
            |""".stripMargin)
      sql("INSERT INTO T VALUES (1, '服务超时', '服务超时'), (2, '正常', '正常')")
      def checkMatches(): Unit = {
        assert(ids("match_any(body, '超时')") == Seq(1))
        assert(ids("match_all(content, '超时')") == Seq(1))
      }
      checkMatches()
      buildIndex()
      checkMatches()
    }
  }

  test("field tokenizer overrides the table default during indexing and evaluation") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, content STRING)
            |TBLPROPERTIES (
            | 'row-tracking.enabled' = 'true',
            | 'data-evolution.enabled' = 'true',
            | 'full-text.tokenizer' = 'simple',
            | 'fields.content.index-options' = '{"tokenizer":"raw"}')
            |""".stripMargin)
      sql("INSERT INTO T VALUES (1, 'hello world'), (2, 'world')")
      assert(ids("match_any(content, 'world')") == Seq(2))
      buildIndex()
      assert(ids("match_all(content, 'world')") == Seq(2))
    }
  }

  test("unindexed scalar evaluation preserves nulls and supports non-literal queries") {
    assert(
      sql("SELECT match_any(NULL, 'x'), match_all('x', NULL)").collect().head == Row(null, null))
    withTable("T") {
      sql("CREATE TABLE T (id INT, content STRING, query_text STRING)")
      sql(
        "INSERT INTO T VALUES (1, 'Paimon', 'paimon lake'), (2, 'lake', 'paimon'), (3, NULL, NULL)")
      assert(ids("match_any(content, query_text)") == Seq(1))
      assert(ids("match_all(content, 'paimon')") == Seq(1))
      assert(ids("match_any(upper(content), 'lake')") == Seq(2))
    }
  }

  test("LATERAL vector_search pushes down MATCH_ANY and MATCH_ALL with custom tokenizers") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, v ARRAY<FLOAT>, content STRING, note STRING, tenant INT)
            |TBLPROPERTIES (
            | 'bucket' = '-1',
            | 'row-tracking.enabled' = 'true',
            | 'data-evolution.enabled' = 'true',
            | 'full-text.tokenizer' = 'simple',
            | 'fields.content.index-options' = '{"tokenizer":"raw"}',
            | 'fields.note.index-options' = '{"tokenizer":"jieba"}',
            | 'vector-index.post-filter.candidates-factor' = '1')
            |""".stripMargin)
      sql("""
            |INSERT INTO T VALUES
            | (1, array(0.0f, 0.0f), 'lake storage', '正常服务', 1),
            | (2, array(2.0f, 0.0f), 'lake', '服务超时重试', 2),
            | (3, array(3.0f, 0.0f), 'lake', '服务超时', 3),
            | (4, array(1.0f, 0.0f), 'other', '服务重试', 4)
            |""".stripMargin)

      sql("""CALL sys.create_global_index(
            |  table => 'test.T',
            |  index_column => 'v',
            |  index_type => 'ivf-flat',
            |  extra_fields => '{"content":"full-text","note":"full-text","tenant":"bitmap"}',
            |  options => 'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=1,ivf-flat.nlist=1')
            |""".stripMargin)
        .collect()

      val queryTable =
        "(SELECT 10 AS qid, array(0.0f, 0.0f) AS qv, 'lake' AS kw, '超时' AS zh_kw) q"

      // Subquery WHERE with raw and jieba tokenizers on k = 1 must prefilter before top-K.
      val subqueryRaw = sql(s"""
                               |SELECT r.id FROM $queryTable, LATERAL (
                               |  SELECT id FROM vector_search('T', 'v', q.qv, 1)
                               |  WHERE MATCH_ANY(content, 'lake')
                               |) r
                               |""".stripMargin)
      assert(subqueryRaw.collect().toSeq == Seq(Row(2)))

      val subqueryJieba = sql(s"""
                                 |SELECT r.id FROM $queryTable, LATERAL (
                                 |  SELECT id FROM vector_search('T', 'v', q.qv, 1)
                                 |  WHERE MATCH_ALL(note, '超时 重试')
                                 |) r
                                 |""".stripMargin)
      assert(subqueryJieba.collect().toSeq == Seq(Row(2)))

      // Outer WHERE on aliased column must push down into LateralVectorSearch.searchFilters.
      val outerPushed = sql(s"""
                               |SELECT r.id FROM $queryTable, LATERAL (
                               |  SELECT id, content AS body FROM vector_search('T', 'v', q.qv, 1)
                               |) r
                               |WHERE MATCH_ANY(r.body, 'lake')
                               |""".stripMargin)
      assert(outerPushed.queryExecution.optimizedPlan.collect {
        case Filter(_, _: LateralVectorSearch) => 1
      }.isEmpty)
      assert(outerPushed.queryExecution.optimizedPlan.collect {
        case lvs: LateralVectorSearch => lvs.searchFilters.size
      } == Seq(1))
      assert(outerPushed.collect().toSeq == Seq(Row(2)))

      // Compound OR predicate combining TextMatch and scalar comparison.
      val orPushed = sql(s"""
                            |SELECT r.id FROM $queryTable, LATERAL (
                            |  SELECT id FROM vector_search('T', 'v', q.qv, 1)
                            |  WHERE MATCH_ANY(content, 'lake') OR tenant = 4
                            |) r
                            |""".stripMargin)
      assert(orPushed.collect().toSeq == Seq(Row(4)))

      val textOrPushed = sql(s"""
                                |SELECT r.id FROM $queryTable, LATERAL (
                                |  SELECT id FROM vector_search('T', 'v', q.qv, 1)
                                |  WHERE MATCH_ANY(content, 'lake') OR MATCH_ANY(note, '重试')
                                |) r
                                |""".stripMargin)
      assert(textOrPushed.collect().toSeq == Seq(Row(4)))

      // Distance-bounded LATERAL top-K with TextMatch prefilter.
      val boundedTopK =
        sql(s"""
               |SELECT r.id FROM $queryTable, LATERAL (
               |  SELECT id FROM vector_search('T', 'v', q.qv, 1, map('max_distance', '5.0'))
               |  WHERE MATCH_ANY(content, 'lake')
               |) r
               |""".stripMargin)
      assert(boundedTopK.collect().toSeq == Seq(Row(2)))

      // Outer dynamic query stays residual and still binds the target column's tokenizer.
      val outerDynamic = sql(s"""
                                |SELECT r.id FROM $queryTable, LATERAL (
                                |  SELECT id, content AS body, note AS summary
                                |  FROM vector_search('T', 'v', q.qv, 4)
                                |) r
                                |WHERE MATCH_ANY(r.body, q.kw) AND MATCH_ANY(r.summary, q.zh_kw)
                                |ORDER BY r.id
                                |""".stripMargin)
      assert(outerDynamic.queryExecution.optimizedPlan.collect {
        case Filter(_, _: LateralVectorSearch) => 1
      }.nonEmpty)
      assert(outerDynamic.collect().toSeq == Seq(Row(2), Row(3)))

      // Subquery projection retains the searched table's column tokenizer.
      val subqueryProjection = sql(s"""
                                      |SELECT r.id, r.matched FROM $queryTable, LATERAL (
                                      |  SELECT id, MATCH_ANY(note, '超时') AS matched
                                      |  FROM vector_search('T', 'v', q.qv, 4)
                                      |) r
                                      |ORDER BY r.id
                                      |""".stripMargin)
      assert(
        subqueryProjection.collect().toSeq ==
          Seq(Row(1, false), Row(2, true), Row(3, true), Row(4, false)))

      // Left Paimon table and right vector_search table retain independent tokenizers.
      withTable("Q") {
        sql("""
              |CREATE TABLE Q (qid INT, qv ARRAY<FLOAT>, qtext STRING)
              |TBLPROPERTIES ('full-text.tokenizer' = 'jieba')
              |""".stripMargin)
        sql("""
              |INSERT INTO Q VALUES
              | (10, array(0.0f, 0.0f), '服务超时'),
              | (20, array(0.0f, 0.0f), '正常服务')
              |""".stripMargin)
        val crossTable = sql("""
                               |SELECT q.qid, r.id FROM Q q, LATERAL (
                               |  SELECT id, content FROM vector_search('T', 'v', q.qv, 1)
                               |) r
                               |WHERE MATCH_ANY(q.qtext, '超时') AND MATCH_ANY(r.content, 'lake')
                               |""".stripMargin)
        assert(crossTable.collect().toSeq == Seq(Row(10, 2)))
      }

      // Non-pushable TextMatch expressions in k > 0 subquery WHERE remain rejected.
      intercept[UnsupportedOperationException] {
        sql(s"""
               |SELECT r.id FROM $queryTable, LATERAL (
               |  SELECT id FROM vector_search('T', 'v', q.qv, 1)
               |  WHERE MATCH_ANY(upper(content), 'lake')
               |) r
               |""".stripMargin).collect()
      }
      intercept[UnsupportedOperationException] {
        sql(s"""
               |SELECT r.id FROM $queryTable, LATERAL (
               |  SELECT id FROM vector_search('T', 'v', q.qv, 1)
               |  WHERE MATCH_ANY(content, NULL)
               |) r
               |""".stripMargin).collect()
      }
    }
  }

  test(
    "distance-range vector_search supports MATCH_ANY and MATCH_ALL pushdown and residual binding") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, v ARRAY<FLOAT>, content STRING, note STRING, tenant INT)
            |TBLPROPERTIES (
            | 'bucket' = '-1',
            | 'row-tracking.enabled' = 'true',
            | 'data-evolution.enabled' = 'true',
            | 'full-text.tokenizer' = 'raw',
            | 'fields.note.index-options' = '{"tokenizer":"jieba"}')
            |""".stripMargin)
      sql("""
            |INSERT INTO T VALUES
            | (1, array(0.0f, 0.0f), 'lake storage', '正常服务', 1),
            | (2, array(1.0f, 0.0f), 'lake', '服务超时重试', 2),
            | (3, array(2.0f, 0.0f), 'lake', '服务超时', 3),
            | (4, array(10.0f, 0.0f), 'lake', '服务超时重试', 4)
            |""".stripMargin)

      sql("""CALL sys.create_global_index(
            |  table => 'test.T',
            |  index_column => 'v',
            |  index_type => 'ivf-flat',
            |  extra_fields => '{"content":"full-text","note":"full-text","tenant":"bitmap"}',
            |  options => 'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=1,ivf-flat.nlist=1')
            |""".stripMargin)
        .collect()

      val table = loadTable("T")
      val predicates = new PredicateBuilder(table.rowType())
      val contentIdx = table.rowType().getFieldIndex("content")
      val noteIdx = table.rowType().getFieldIndex("note")
      val rawOptions = TextMatch.options(table.coreOptions(), "content")
      val jiebaOptions = TextMatch.options(table.coreOptions(), "note")
      val expectedRawPred = predicates.textMatch(contentIdx, "lake", false, rawOptions)
      val expectedJiebaPred = predicates.textMatch(noteIdx, "超时 重试", true, jiebaOptions)

      // Single-query k = 0 (VectorRangeSearch): pushdown with custom tokenizers and no FilterExec.
      val singleRange = sql("""
                              |SELECT id FROM vector_search(
                              |  'T', 'v', array(0.0f, 0.0f), 0, map('max_distance', '5.0'))
                              |WHERE MATCH_ANY(content, 'lake') AND MATCH_ALL(note, '超时 重试')
                              |ORDER BY id
                              |""".stripMargin)
      assert(singleRange.queryExecution.sparkPlan.collect {
        case exec: LateralVectorSearchExec => exec.rangePredicates.toSet
      } == Seq(Set(expectedRawPred, expectedJiebaPred)))
      assert(singleRange.queryExecution.sparkPlan.collect { case f: FilterExec => f }.isEmpty)
      assert(singleRange.collect().toSeq == Seq(Row(2)))

      // Single-query k = 0 compound OR pushdown.
      val singleRangeOr = sql("""
                                |SELECT id FROM vector_search(
                                |  'T', 'v', array(0.0f, 0.0f), 0, map('max_distance', '5.0'))
                                |WHERE MATCH_ANY(content, 'lake') OR tenant = 1
                                |ORDER BY id
                                |""".stripMargin)
      assert(singleRangeOr.queryExecution.sparkPlan.collect { case f: FilterExec => f }.isEmpty)
      assert(singleRangeOr.collect().toSeq == Seq(Row(1), Row(2), Row(3)))

      // Single-query k = 0 residual cases: NOT, NULL query, dynamic query, and projection binding.
      val singleRangeNot = sql("""
                                 |SELECT id FROM vector_search(
                                 |  'T', 'v', array(0.0f, 0.0f), 0, map('max_distance', '5.0'))
                                 |WHERE NOT MATCH_ANY(content, 'lake')
                                 |ORDER BY id
                                 |""".stripMargin)
      assert(singleRangeNot.queryExecution.sparkPlan.collect { case f: FilterExec => f }.nonEmpty)
      assert(singleRangeNot.collect().toSeq == Seq(Row(1)))

      assert(sql("""
                   |SELECT id FROM vector_search(
                   |  'T', 'v', array(0.0f, 0.0f), 0, map('max_distance', '5.0'))
                   |WHERE MATCH_ANY(content, NULL)
                   |""".stripMargin).collect().isEmpty)

      val singleRangeDynamic = sql("""
                                     |SELECT id FROM vector_search(
                                     |  'T', 'v', array(0.0f, 0.0f), 0, map('max_distance', '5.0'))
                                     |WHERE MATCH_ANY(content, split(content, ' ')[0])
                                     |ORDER BY id
                                     |""".stripMargin)
      assert(singleRangeDynamic.queryExecution.sparkPlan.collect {
        case f: FilterExec => f
      }.nonEmpty)
      assert(singleRangeDynamic.collect().toSeq == Seq(Row(2), Row(3)))

      assert(
        sql("""
              |SELECT id, MATCH_ANY(note, '超时') FROM vector_search(
              |  'T', 'v', array(0.0f, 0.0f), 0, map('max_distance', '5.0'))
              |ORDER BY id
              |""".stripMargin).collect().toSeq == Seq(Row(1, false), Row(2, true), Row(3, true)))

      val queryTable = "(SELECT 10 AS qid, array(0.0f, 0.0f) AS qv, '重试' AS zh_kw) q"

      // LATERAL k = 0 subquery WHERE: resolved before BindTextMatch, must still bind raw options.
      val lateralRangeSubquery = sql(s"""
                                        |SELECT r.id FROM $queryTable, LATERAL (
                                        |  SELECT id FROM vector_search(
                                        |    'T', 'v', q.qv, 0, map('max_distance', '5.0'))
                                        |  WHERE MATCH_ANY(content, 'lake')
                                        |) r
                                        |ORDER BY r.id
                                        |""".stripMargin)
      assert(lateralRangeSubquery.queryExecution.optimizedPlan.collect {
        case lvs: LateralVectorSearch => lvs.rangePredicates
      } == Seq(Seq(expectedRawPred)))
      assert(lateralRangeSubquery.collect().toSeq == Seq(Row(2), Row(3)))

      // LATERAL k = 0 outer WHERE on aliased column pushes down into rangePredicates.
      val lateralRangeOuter = sql(s"""
                                     |SELECT r.id FROM $queryTable, LATERAL (
                                     |  SELECT id, content AS body FROM vector_search(
                                     |    'T', 'v', q.qv, 0, map('max_distance', '5.0'))
                                     |) r
                                     |WHERE MATCH_ANY(r.body, 'lake')
                                     |ORDER BY r.id
                                     |""".stripMargin)
      assert(lateralRangeOuter.queryExecution.optimizedPlan.collect {
        case Filter(_, _: LateralVectorSearch) => 1
      }.isEmpty)
      assert(lateralRangeOuter.queryExecution.optimizedPlan.collect {
        case lvs: LateralVectorSearch => lvs.rangePredicates
      } == Seq(Seq(expectedRawPred)))
      assert(lateralRangeOuter.collect().toSeq == Seq(Row(2), Row(3)))

      // LATERAL k = 0 mixed pushable + residual filter: pushes literal, binds residual tokenizer.
      val lateralRangeMixed = sql(s"""
                                     |SELECT r.id FROM $queryTable, LATERAL (
                                     |  SELECT id FROM vector_search(
                                     |    'T', 'v', q.qv, 0, map('max_distance', '5.0'))
                                     |  WHERE MATCH_ANY(content, 'lake') AND MATCH_ANY(note, q.zh_kw)
                                     |) r
                                     |ORDER BY r.id
                                     |""".stripMargin)
      assert(lateralRangeMixed.queryExecution.optimizedPlan.collect {
        case lvs: LateralVectorSearch => lvs.rangePredicates
      } == Seq(Seq(expectedRawPred)))
      assert(lateralRangeMixed.collect().toSeq == Seq(Row(2)))
    }
  }

  test("vector_search preserves the default tokenizer after UNION pushdown and IF folding") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, v ARRAY<FLOAT>, content STRING)
            |TBLPROPERTIES (
            | 'bucket' = '-1',
            | 'row-tracking.enabled' = 'true',
            | 'data-evolution.enabled' = 'true',
            | 'full-text.tokenizer' = 'raw')
            |""".stripMargin)
      sql("""
            |INSERT INTO T VALUES
            | (1, array(0.0f, 0.0f), 'lake storage'),
            | (2, array(1.0f, 0.0f), 'lake')
            |""".stripMargin)
      sql("""CALL sys.create_global_index(
            |  table => 'test.T',
            |  index_column => 'v',
            |  index_type => 'ivf-flat',
            |  options => 'ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.nlist=1')
            |""".stripMargin)
        .collect()

      val rowType = loadTable("T").rowType()
      val expected = new PredicateBuilder(rowType)
        .textMatch(rowType.getFieldIndex("content"), "lake", false, "{}")
      val range = "0, map('max_distance', '5.0')"
      val single = s"SELECT id, content FROM vector_search('T', 'v', array(0.0f, 0.0f), $range)"

      def lateral(args: String): String =
        s"""
           |SELECT r.id, r.content FROM (SELECT array(0.0f, 0.0f) AS qv) q, LATERAL (
           |  SELECT id, content FROM vector_search('T', 'v', q.qv, $args)
           |) r
           |""".stripMargin

      def unionQuery(search: String): String =
        s"""
           |SELECT id FROM ($search UNION ALL SELECT 3 AS id, 'lake' AS content)
           |WHERE MATCH_ANY(content, 'lake') ORDER BY id
           |""".stripMargin

      def checkRange(query: String, rows: Row*): Unit = withClue(query) {
        val result = sql(query)
        val plan = result.queryExecution.sparkPlan
        val pushed = plan.collect { case exec: LateralVectorSearchExec => exec.rangePredicates }
        assert(pushed == Seq(Seq(expected)))
        assert(plan.collect { case f: FilterExec => f }.isEmpty)
        assert(result.collect().toSeq == rows)
      }

      Seq(single, lateral(range)).foreach {
        search =>
          checkRange(unionQuery(search), Row(1), Row(2), Row(3))
          checkRange(
            s"""
               |SELECT id FROM ($search)
               |WHERE MATCH_ANY(IF(true, content, 'other'), 'lake') ORDER BY id
               |""".stripMargin,
            Row(1),
            Row(2)
          )
      }

      assert(sql(unionQuery(lateral("2"))).collect().toSeq == Seq(Row(1), Row(2), Row(3)))
    }
  }

  test("standalone full-text index prefilters LATERAL top-K, distance-range pushes down MATCH_ANY") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, v ARRAY<FLOAT>, content STRING)
            |TBLPROPERTIES (
            | 'bucket' = '-1',
            | 'row-tracking.enabled' = 'true',
            | 'data-evolution.enabled' = 'true',
            | 'fields.content.index-options' = '{"tokenizer":"raw"}',
            | 'vector-index.post-filter.candidates-factor' = '1')
            |""".stripMargin)
      sql("""
            |INSERT INTO T VALUES
            | (1, array(0.0f, 0.0f), 'lake storage'),
            | (2, array(2.0f, 0.0f), 'lake'),
            | (3, array(10.0f, 0.0f), 'lake')
            |""".stripMargin)
      sql("""CALL sys.create_global_index(
            |  table => 'test.T',
            |  index_column => 'v',
            |  index_type => 'ivf-flat',
            |  options => 'ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.nlist=1')
            |""".stripMargin)
        .collect()
      buildIndex()

      val queryTable = "(SELECT array(0.0f, 0.0f) AS qv) q"
      assert(sql(s"""
                    |SELECT r.id FROM $queryTable, LATERAL (
                    |  SELECT id FROM vector_search('T', 'v', q.qv, 1)
                    |  WHERE MATCH_ANY(content, 'lake')
                    |) r
                    |""".stripMargin).collect().toSeq == Seq(Row(2)))

      // VectorRangeRead evaluates non-centroid scalar predicates via FilteredRowIdReader.
      val singleRange = sql("""
                              |SELECT id FROM vector_search(
                              |  'T', 'v', array(0.0f, 0.0f), 0, map('max_distance', '5.0'))
                              |WHERE MATCH_ANY(content, 'lake')
                              |""".stripMargin)
      val table = loadTable("T")
      val rawOptions = TextMatch.options(table.coreOptions(), "content")
      val expected = new PredicateBuilder(table.rowType())
        .textMatch(table.rowType().getFieldIndex("content"), "lake", false, rawOptions)
      assert(singleRange.queryExecution.sparkPlan.collect {
        case exec: LateralVectorSearchExec => exec.rangePredicates
      } == Seq(Seq(expected)))
      assert(singleRange.queryExecution.sparkPlan.collect { case f: FilterExec => f }.isEmpty)
      assert(singleRange.collect().toSeq == Seq(Row(2)))
    }
  }

  test("non-data-evolution vector_search keeps MATCH_ANY residual with bound tokenizer") {
    withTable("PK_T") {
      sql("""
            |CREATE TABLE PK_T (id INT, content STRING, v ARRAY<FLOAT>)
            |TBLPROPERTIES (
            | 'primary-key' = 'id',
            | 'bucket' = '1',
            | 'deletion-vectors.enabled' = 'true',
            | 'vector-field' = 'v',
            | 'field.v.vector-dim' = '2',
            | 'global-index.ivf-flat.index-columns' = 'v',
            | 'ivf-flat.distance.metric' = 'l2',
            | 'ivf-flat.nlist' = '1',
            | 'full-text.tokenizer' = 'raw')
            |""".stripMargin)
      sql("""
            |INSERT INTO PK_T VALUES
            | (1, 'lake storage', array(0.0f, 0.0f)),
            | (2, 'lake', array(1.0f, 0.0f))
            |""".stripMargin)

      val singleRange = sql("""
                              |SELECT id FROM vector_search(
                              |  'PK_T', 'v', array(0.0f, 0.0f), 0, map('max_distance', '5.0'))
                              |WHERE MATCH_ANY(content, 'lake')
                              |""".stripMargin)
      assert(singleRange.queryExecution.sparkPlan.collect {
        case exec: LateralVectorSearchExec => exec.rangePredicates
      } == Seq(Nil))
      assert(singleRange.queryExecution.sparkPlan.collect { case f: FilterExec => f }.nonEmpty)
      assert(singleRange.collect().toSeq == Seq(Row(2)))

      val queryTable = "(SELECT array(0.0f, 0.0f) AS qv) q"
      val lateralTopK = sql(s"""
                               |SELECT r.id FROM $queryTable, LATERAL (
                               |  SELECT id, content FROM vector_search('PK_T', 'v', q.qv, 2)
                               |) r
                               |WHERE MATCH_ANY(r.content, 'lake')
                               |""".stripMargin)
      assert(lateralTopK.queryExecution.optimizedPlan.collect {
        case lvs: LateralVectorSearch => lvs.searchFilters
      } == Seq(Nil))
      assert(lateralTopK.queryExecution.optimizedPlan.collect {
        case Filter(_, _: LateralVectorSearch) => 1
      }.nonEmpty)
      assert(lateralTopK.collect().toSeq == Seq(Row(2)))
    }
  }
}
