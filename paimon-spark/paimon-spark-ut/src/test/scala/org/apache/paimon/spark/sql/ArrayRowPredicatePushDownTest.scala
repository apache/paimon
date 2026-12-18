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
import org.apache.paimon.data.{BinaryString, GenericArray, GenericRow, Timestamp}
import org.apache.paimon.predicate.{ArrayContains, ArrayContainsAll, ArraysOverlap, LeafPredicate, PredicateBuilder}
import org.apache.paimon.schema.Schema
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.types.{DataField, DataTypes}

import org.apache.spark.sql.Row

import scala.collection.JavaConverters._

/** Spark SQL predicate pushdown tests for scalar ARRAY and ARRAY<ROW> child fields. */
class ArrayRowPredicatePushDownTest extends PaimonSparkTestBase {

  test("push down ARRAY<ROW> field projection, transform, and exists predicates") {
    withTable("t") {
      val structType =
        "STRUCT<tag_id: BIGINT, tag_key: STRING, tag_value: STRING, ignored: ARRAY<INT>, nested: STRUCT<a: INT>>"
      val arrayType = s"ARRAY<$structType>"
      sql(s"""
             |CREATE TABLE t (
             |  id INT,
             |  probe BIGINT,
             |  labels ARRAY<STRING>,
             |  tags $arrayType
             |) TBLPROPERTIES (
             |  'bucket' = '-1',
             |  'row-tracking.enabled' = 'true',
             |  'data-evolution.enabled' = 'true',
             |  'global-index.enabled' = 'true',
             |  'fields.tags.index-options' = '{"fields":"tag_id,tag_key,tag_value"}'
             |)
             |""".stripMargin)

      sql(s"""
             |INSERT INTO t VALUES
             |  (1, 10L, array('red', 'blue'), array(
             |    named_struct('tag_id', 10L, 'tag_key', 'room', 'tag_value', 'kitchen', 'ignored', array(1), 'nested', named_struct('a', 1)),
             |    named_struct('tag_id', 20L, 'tag_key', 'scene', 'tag_value', 'office', 'ignored', array(2), 'nested', named_struct('a', 2)))),
             |  (2, 20L, array('green'), array(
             |    named_struct('tag_id', 20L, 'tag_key', 'room', 'tag_value', 'bedroom', 'ignored', array(3), 'nested', named_struct('a', 3)),
             |    named_struct('tag_id', 30L, 'tag_key', 'scene', 'tag_value', 'kitchen', 'ignored', array(4), 'nested', named_struct('a', 4)))),
             |  (3, 10L, CAST(NULL AS ARRAY<STRING>), CAST(NULL AS $arrayType)),
             |  (4, 10L, array(CAST(NULL AS STRING)), array(CAST(NULL AS $structType))),
             |  (5, 10L, array(), CAST(array() AS $arrayType))
             |""".stripMargin)

      sql(
        "CALL sys.create_global_index(table => 'test.t', index_column => 'tags', index_type => 'multivalue')")

      val builder = new PredicateBuilder(loadTable("t").rowType())
      val room = BinaryString.fromString("room")
      val kitchen = BinaryString.fromString("kitchen")
      val scene = BinaryString.fromString("scene")
      val red = BinaryString.fromString("red")
      val blue = BinaryString.fromString("blue")
      val green = BinaryString.fromString("green")

      // 1. array_contains(tags.tag_id, 10L)
      val q1 = "SELECT id FROM t WHERE array_contains(tags.tag_id, 10L) ORDER BY id"
      assert(
        getPaimonScan(q1).pushedDataFilters.contains(builder.arrayContains("tags.tag_id", 10L)))
      checkAnswer(sql(q1), Seq(Row(1)))
      assert(sql(s"EXPLAIN $q1").collect().nonEmpty)

      // 2. arrays_overlap(tags.tag_id, array(10L, 30L)) and reversed argument order
      val q2a = "SELECT id FROM t WHERE arrays_overlap(tags.tag_id, array(10L, 30L)) ORDER BY id"
      val q2b = "SELECT id FROM t WHERE arrays_overlap(array(10L, 30L), tags.tag_id) ORDER BY id"
      val expectedOverlap =
        builder.arraysOverlap("tags.tag_id", Seq[Object](Long.box(10L), Long.box(30L)).asJava)
      assert(getPaimonScan(q2a).pushedDataFilters.contains(expectedOverlap))
      assert(getPaimonScan(q2b).pushedDataFilters.contains(expectedOverlap))
      checkAnswer(sql(q2a), Seq(Row(1), Row(2)))
      checkAnswer(sql(q2b), Seq(Row(1), Row(2)))

      // 3. array_contains(transform(tags, x -> x.tag_key), 'room')
      val q3 =
        "SELECT id FROM t WHERE array_contains(transform(tags, x -> x.tag_key), 'room') ORDER BY id"
      assert(
        getPaimonScan(q3).pushedDataFilters.contains(builder.arrayContains("tags.tag_key", room)))
      checkAnswer(sql(q3), Seq(Row(1), Row(2)))

      // 4. arrays_overlap(transform(tags, (x, i) -> x.tag_key), array('scene', 'missing'))
      val q4 =
        "SELECT id FROM t WHERE arrays_overlap(transform(tags, (x, i) -> x.tag_key), array('scene', 'missing')) ORDER BY id"
      assert(
        getPaimonScan(q4).pushedDataFilters.contains(
          builder.arraysOverlap(
            "tags.tag_key",
            Seq[Object](scene, BinaryString.fromString("missing")).asJava)))
      checkAnswer(sql(q4), Seq(Row(1), Row(2)))

      // 5. exists(tags, x -> x.tag_id = 10L) and symmetric literal = x.tag_id
      val q5a = "SELECT id FROM t WHERE exists(tags, x -> x.tag_id = 10L) ORDER BY id"
      val q5b = "SELECT id FROM t WHERE exists(tags, x -> 10L = x.tag_id) ORDER BY id"
      assert(
        getPaimonScan(q5a).pushedDataFilters.contains(builder.arrayContains("tags.tag_id", 10L)))
      assert(
        getPaimonScan(q5b).pushedDataFilters.contains(builder.arrayContains("tags.tag_id", 10L)))
      checkAnswer(sql(q5a), Seq(Row(1)))
      checkAnswer(sql(q5b), Seq(Row(1)))

      // 6. exists(tags, x -> x.tag_id IN (10L, 30L)) and large IN (>10 items -> InSet)
      val q6a = "SELECT id FROM t WHERE exists(tags, x -> x.tag_id IN (10L, 30L)) ORDER BY id"
      assert(getPaimonScan(q6a).pushedDataFilters.contains(expectedOverlap))
      checkAnswer(sql(q6a), Seq(Row(1), Row(2)))

      val largeInList = (10L to 25L).map(v => s"${v}L").mkString(", ")
      val q6b = s"SELECT id FROM t WHERE exists(tags, x -> x.tag_id IN ($largeInList)) ORDER BY id"
      assert(getPaimonScan(q6b).pushedDataFilters.exists {
        case leaf: LeafPredicate =>
          leaf.function() == ArraysOverlap.INSTANCE &&
          leaf.literals().asScala.contains(Long.box(10L)) &&
          leaf.literals().asScala.contains(Long.box(20L))
        case _ => false
      })
      checkAnswer(sql(q6b), Seq(Row(1), Row(2)))

      // 7. Scalar ARRAY<T> exists: x = 'red' and x IN ('blue', 'green')
      val q7a = "SELECT id FROM t WHERE exists(labels, x -> x = 'red') ORDER BY id"
      assert(getPaimonScan(q7a).pushedDataFilters.contains(builder.arrayContains(2, red)))
      checkAnswer(sql(q7a), Seq(Row(1)))

      val q7b = "SELECT id FROM t WHERE exists(labels, x -> x IN ('blue', 'green')) ORDER BY id"
      assert(
        getPaimonScan(q7b).pushedDataFilters.contains(
          builder.arraysOverlap(2, Seq[Object](blue, green).asJava)))
      checkAnswer(sql(q7b), Seq(Row(1), Row(2)))

      // 8. Conjunctive exists: pushes down BOTH candidate child predicates while Spark residual
      //    filter enforces same-element match (row 2 has 'room'/'bedroom' and 'scene'/'kitchen',
      //    so only row 1 matches!).
      val q8 =
        "SELECT id FROM t WHERE exists(tags, x -> x.tag_key = 'room' AND x.tag_value = 'kitchen') ORDER BY id"
      val q8Filters = getPaimonScan(q8).pushedDataFilters
      assert(q8Filters.contains(builder.arrayContains("tags.tag_key", room)))
      assert(q8Filters.contains(builder.arrayContains("tags.tag_value", kitchen)))
      checkAnswer(sql(q8), Seq(Row(1)))

      // 9. Projecting a sibling child field alongside array child filter works cleanly.
      val q9 = "SELECT id, tags.tag_key FROM t WHERE array_contains(tags.tag_id, 10L)"
      assert(
        getPaimonScan(q9).pushedDataFilters.contains(builder.arrayContains("tags.tag_id", 10L)))
      checkAnswer(sql(q9), Seq(Row(1, Seq("room", "scene"))))

      // 10. Negative / safety cases must NOT push down array predicates and must return exact rows.
      def hasArrayPredicate(query: String): Boolean = {
        getPaimonScan(query).pushedDataFilters.exists {
          case leaf: LeafPredicate =>
            leaf.function() == ArrayContains.INSTANCE ||
            leaf.function() == ArraysOverlap.INSTANCE ||
            leaf.function() == ArrayContainsAll.INSTANCE
          case _ => false
        }
      }

      val qNot = "SELECT id FROM t WHERE NOT array_contains(tags.tag_id, 10L) ORDER BY id"
      assert(!hasArrayPredicate(qNot))
      checkAnswer(sql(qNot), Seq(Row(2), Row(5)))

      val qNotExists = "SELECT id FROM t WHERE NOT exists(tags, x -> x.tag_id = 10L) ORDER BY id"
      assert(!hasArrayPredicate(qNotExists))
      checkAnswer(sql(qNotExists), Seq(Row(2), Row(5)))

      // Row 2 yields NULL for the first EXISTS and false for the second. Only row 5 has no tags.
      val qNotExistsWithNull =
        "SELECT id FROM t WHERE NOT exists(tags, x -> x.tag_id IN (10L, 40L, NULL)) " +
          "AND NOT exists(tags, x -> x.tag_id IN (10L, 40L))"
      checkAnswer(sql(qNotExistsWithNull), Seq(Row(5)))

      val qDynamic = "SELECT id FROM t WHERE array_contains(tags.tag_id, probe) ORDER BY id"
      assert(!hasArrayPredicate(qDynamic))
      checkAnswer(sql(qDynamic), Seq(Row(1), Row(2)))

      val qNullLit =
        "SELECT id FROM t WHERE array_contains(tags.tag_id, CAST(NULL AS BIGINT)) ORDER BY id"
      checkAnswer(sql(qNullLit), Seq.empty)

      val qNullInExists =
        "SELECT id FROM t WHERE exists(tags, x -> x.tag_id IN (CAST(NULL AS BIGINT))) ORDER BY id"
      assert(!hasArrayPredicate(qNullInExists))
      checkAnswer(sql(qNullInExists), Seq.empty)

      val qCompositeChild =
        "SELECT id FROM t WHERE array_contains(tags.ignored, array(1)) ORDER BY id"
      assert(!hasArrayPredicate(qCompositeChild))
      checkAnswer(sql(qCompositeChild), Seq(Row(1)))

      val qCompositeChildExists =
        "SELECT id FROM t WHERE exists(tags, x -> x.ignored = array(1)) ORDER BY id"
      assert(!hasArrayPredicate(qCompositeChildExists))
      checkAnswer(sql(qCompositeChildExists), Seq(Row(1)))

      val qConjunctiveExistsWithComposite =
        "SELECT id FROM t WHERE exists(tags, x -> x.ignored = array(1) AND x.tag_id = 10L) ORDER BY id"
      val compositeConjFilters = getPaimonScan(qConjunctiveExistsWithComposite).pushedDataFilters
      assert(compositeConjFilters.contains(builder.arrayContains("tags.tag_id", 10L)))
      assert(compositeConjFilters.count {
        case leaf: LeafPredicate =>
          leaf.function() == ArrayContains.INSTANCE ||
          leaf.function() == ArraysOverlap.INSTANCE
        case _ => false
      } == 1)
      checkAnswer(sql(qConjunctiveExistsWithComposite), Seq(Row(1)))

      val qConjunctiveExistsWithStruct =
        "SELECT id FROM t WHERE exists(tags, x -> x.nested = named_struct('a', 1) AND x.tag_id = 10L) ORDER BY id"
      val structConjFilters = getPaimonScan(qConjunctiveExistsWithStruct).pushedDataFilters
      assert(structConjFilters.contains(builder.arrayContains("tags.tag_id", 10L)))
      assert(structConjFilters.count {
        case leaf: LeafPredicate =>
          leaf.function() == ArrayContains.INSTANCE ||
          leaf.function() == ArraysOverlap.INSTANCE
        case _ => false
      } == 1)
      checkAnswer(sql(qConjunctiveExistsWithStruct), Seq(Row(1)))

      val qNestedDepth = "SELECT id FROM t WHERE array_contains(tags.nested.a, 1) ORDER BY id"
      assert(!hasArrayPredicate(qNestedDepth))
      checkAnswer(sql(qNestedDepth), Seq(Row(1)))
    }
  }

  test("do not push down array predicates on TIMESTAMP(9) columns or ARRAY<ROW> children") {
    withTable("ts9_arr") {
      val elementType = DataTypes.ROW(new DataField(10, "stamp", DataTypes.TIMESTAMP(9)))
      val schema = Schema
        .newBuilder()
        .column("id", DataTypes.INT())
        .column("stamps", DataTypes.ARRAY(DataTypes.TIMESTAMP(9)))
        .column("tags", DataTypes.ARRAY(elementType))
        .option("bucket", "-1")
        .option("row-tracking.enabled", "true")
        .option("data-evolution.enabled", "true")
        .build()
      paimonCatalog.createTable(Identifier.create("test", "ts9_arr"), schema, false)

      val table = loadTable("ts9_arr")
      val writeBuilder = table.newBatchWriteBuilder()
      val write = writeBuilder.newWrite()
      val commit = writeBuilder.newCommit()
      try {
        val ts100ns = Timestamp.fromEpochMillis(0L, 100)
        write.write(
          GenericRow.of(
            Int.box(1),
            new GenericArray(Array[Object](ts100ns)),
            new GenericArray(Array[Object](GenericRow.of(ts100ns)))))
        commit.commit(write.prepareCommit())
      } finally {
        write.close()
        commit.close()
      }

      val literal = sql("SELECT CAST(stamps[0] AS STRING) FROM ts9_arr").collect().head.getString(0)

      Seq(
        s"SELECT id FROM ts9_arr WHERE array_contains(stamps, timestamp'$literal')",
        s"SELECT id FROM ts9_arr WHERE arrays_overlap(stamps, array(timestamp'$literal'))",
        s"SELECT id FROM ts9_arr WHERE array_contains(tags.stamp, timestamp'$literal')",
        s"SELECT id FROM ts9_arr WHERE exists(tags, x -> x.stamp = timestamp'$literal')"
      ).foreach {
        query =>
          assert(
            !getPaimonScan(query).pushedDataFilters.exists {
              case leaf: LeafPredicate =>
                leaf.function() == ArrayContains.INSTANCE ||
                leaf.function() == ArraysOverlap.INSTANCE
              case _ => false
            },
            s"Unexpected pushdown for sub-microsecond timestamp query: $query"
          )
          checkAnswer(sql(query), Seq(Row(1)))
      }
    }
  }

  test("push down array predicates with single-digit integer literals") {
    withTable("single_digit_arr") {
      sql("""
            |CREATE TABLE single_digit_arr (
            |  id INT,
            |  nums ARRAY<INT>,
            |  tags ARRAY<STRUCT<k: INT, tag_key: STRING>>
            |) TBLPROPERTIES (
            |  'bucket' = '-1',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true'
            |)
            |""".stripMargin)

      sql("""
            |INSERT INTO single_digit_arr VALUES
            |  (1, array(0, 1), array(named_struct('k', 1, 'tag_key', 'room'))),
            |  (2, array(2, 9), array(named_struct('k', 0, 'tag_key', 'scene'), named_struct('k', 9, 'tag_key', 'room'))),
            |  (3, array(10), array(named_struct('k', 10, 'tag_key', 'room')))
            |""".stripMargin)

      val builder = new PredicateBuilder(loadTable("single_digit_arr").rowType())
      val room = BinaryString.fromString("room")

      val qExists1 = "SELECT id FROM single_digit_arr WHERE exists(tags, x -> x.k = 1) ORDER BY id"
      assert(getPaimonScan(qExists1).pushedDataFilters.contains(builder.arrayContains("tags.k", 1)))
      assert(sql(s"EXPLAIN EXTENDED $qExists1").collect().nonEmpty)
      checkAnswer(sql(qExists1), Seq(Row(1)))

      val qExists0 = "SELECT id FROM single_digit_arr WHERE exists(tags, x -> x.k = 0) ORDER BY id"
      assert(getPaimonScan(qExists0).pushedDataFilters.contains(builder.arrayContains("tags.k", 0)))
      assert(sql(s"EXPLAIN EXTENDED $qExists0").collect().nonEmpty)
      checkAnswer(sql(qExists0), Seq(Row(2)))

      val qContainsField =
        "SELECT id FROM single_digit_arr WHERE array_contains(tags.k, 1) ORDER BY id"
      assert(
        getPaimonScan(qContainsField).pushedDataFilters
          .contains(builder.arrayContains("tags.k", 1)))
      assert(sql(s"EXPLAIN EXTENDED $qContainsField").collect().nonEmpty)
      checkAnswer(sql(qContainsField), Seq(Row(1)))

      val qContainsScalar =
        "SELECT id FROM single_digit_arr WHERE array_contains(nums, 1) ORDER BY id"
      assert(getPaimonScan(qContainsScalar).pushedDataFilters.contains(builder.arrayContains(1, 1)))
      assert(sql(s"EXPLAIN EXTENDED $qContainsScalar").collect().nonEmpty)
      checkAnswer(sql(qContainsScalar), Seq(Row(1)))

      val qConjunctive =
        "SELECT id FROM single_digit_arr WHERE exists(tags, x -> x.k = 1 AND x.tag_key = 'room') ORDER BY id"
      val conjFilters = getPaimonScan(qConjunctive).pushedDataFilters
      assert(conjFilters.contains(builder.arrayContains("tags.k", 1)))
      assert(conjFilters.contains(builder.arrayContains("tags.tag_key", room)))
      assert(sql(s"EXPLAIN EXTENDED $qConjunctive").collect().nonEmpty)
      checkAnswer(sql(qConjunctive), Seq(Row(1)))

      val qExistsIn =
        "SELECT id FROM single_digit_arr WHERE exists(tags, x -> x.k IN (1, 9)) ORDER BY id"
      assert(
        getPaimonScan(qExistsIn).pushedDataFilters.contains(
          builder.arraysOverlap("tags.k", Seq[Object](Int.box(1), Int.box(9)).asJava)))
      assert(sql(s"EXPLAIN EXTENDED $qExistsIn").collect().nonEmpty)
      checkAnswer(sql(qExistsIn), Seq(Row(1), Row(2)))
    }
  }
}
