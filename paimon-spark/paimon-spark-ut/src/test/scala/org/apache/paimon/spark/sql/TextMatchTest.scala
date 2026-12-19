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

import org.apache.spark.sql.Row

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

  test("case-insensitive field options override table defaults during indexing and evaluation") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, content STRING)
            |TBLPROPERTIES (
            | 'row-tracking.enabled' = 'true',
            | 'data-evolution.enabled' = 'true',
            | 'full-text.tokenizer' = 'simple',
            | 'fields.content.index-options' = '{"TOKENIZER":"raw"}')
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
}
