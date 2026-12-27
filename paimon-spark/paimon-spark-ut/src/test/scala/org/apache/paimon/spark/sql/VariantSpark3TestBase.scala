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
import org.apache.paimon.data.{GenericRow, InternalRow}
import org.apache.paimon.data.variant.{GenericVariantBuilder, GenericVariantUtil, Variant}
import org.apache.paimon.predicate.Predicate
import org.apache.paimon.schema.Schema
import org.apache.paimon.spark.{PaimonSparkTestBase, SparkFilterConverter, SparkV2FilterConverter}
import org.apache.paimon.types.DataTypes

import org.apache.spark.sql.PaimonUtils.translateFilterV2
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.plans.logical.Filter
import org.apache.spark.sql.sources.EqualTo
import org.apache.spark.sql.types.StringType

import java.time.LocalDate

import scala.collection.JavaConverters._

/** Spark 3 has no VARIANT type; it is exposed as a JSON string. */
abstract class VariantSpark3TestBase extends PaimonSparkTestBase with SparkVersionSupport {

  private def withVariantTable(name: String, schema: Schema)(f: => Unit): Unit = {
    val identifier = Identifier.create(dbName0, name)
    paimonCatalog.createTable(identifier, schema, false)
    try f
    finally paimonCatalog.dropTable(identifier, true)
  }

  private def forEachWritePath(f: => Unit): Unit = {
    for (useV2Write <- Seq("true", "false")) {
      withSparkSQLConf("spark.paimon.write.use-v2-write" -> useV2Write)(f)
    }
  }

  private def writeVariantRow(name: String, variant: Variant): Unit = {
    val builder = loadTable(name).newBatchWriteBuilder()
    val write = builder.newWrite()
    val commit = builder.newCommit()
    try {
      write.write(GenericRow.of(Integer.valueOf(1), variant))
      commit.commit(write.prepareCommit())
    } finally {
      write.close()
      commit.close()
    }
  }

  private def readVariantRow(name: String): Variant = {
    val readBuilder = loadTable(name).newReadBuilder()
    val read = readBuilder.newRead()
    var variant: Variant = null
    readBuilder.newScan().plan().splits().asScala.foreach {
      split =>
        val reader = read.createReader(split)
        try {
          reader.forEachRemaining((row: InternalRow) => { variant = row.getVariant(1).copy(); () })
        } finally {
          reader.close()
        }
    }
    variant
  }

  test("Paimon Variant: read and write variant as json string") {
    forEachWritePath {
      withVariantTable(
        "variant_t",
        Schema.newBuilder.column("id", DataTypes.INT()).column("v", DataTypes.VARIANT()).build) {
        sql("""
              |INSERT INTO variant_t VALUES
              | (1, '{"age":26,"city":"Beijing"}'),
              | (2, '{"age":27,"city":"Hangzhou"}'),
              | (3, null)
              |""".stripMargin)

        assert(sql("SELECT v FROM variant_t").schema.fields.head.dataType == StringType)
        checkAnswer(
          sql("SELECT * FROM variant_t ORDER BY id"),
          Seq(
            Row(1, "{\"age\":26,\"city\":\"Beijing\"}"),
            Row(2, "{\"age\":27,\"city\":\"Hangzhou\"}"),
            Row(3, null)
          )
        )
        checkAnswer(
          sql("SELECT get_json_object(v, '$.age') FROM variant_t ORDER BY id"),
          Seq(Row("26"), Row("27"), Row(null))
        )
      }
    }
  }

  test("Paimon Variant: filter on variant column") {
    withVariantTable(
      "variant_filter_t",
      Schema.newBuilder.column("id", DataTypes.INT()).column("v", DataTypes.VARIANT()).build) {
      sql("""
            |INSERT INTO variant_filter_t VALUES
            | (1, '{"age":26,"city":"Beijing"}'),
            | (2, '{"age":27,"city":"Hangzhou"}'),
            | (3, null)
            |""".stripMargin)

      def ids(predicate: String): Seq[Row] =
        sql(s"SELECT id FROM variant_filter_t WHERE $predicate ORDER BY id").collect().toSeq

      val beijing = "'{\"age\":26,\"city\":\"Beijing\"}'"
      assert(ids("v IS NULL") == Seq(Row(3)))
      assert(ids("v IS NOT NULL") == Seq(Row(1), Row(2)))
      assert(ids(s"v = $beijing") == Seq(Row(1)))
      assert(ids(s"v IN ($beijing, 'x')") == Seq(Row(1)))
      assert(ids("v LIKE '%Hangzhou%'") == Seq(Row(2)))
      assert(ids("upper(v) LIKE '%BEIJING%'") == Seq(Row(1)))

      // Only null checks on VARIANT can be pushed down; comparisons with a string literal can't.
      // Spark 3.2 has no V2 filter pushdown, so its scan builder uses the V1 converter.
      val rowType = loadTable("variant_filter_t").rowType()
      val v1Converter = new SparkFilterConverter(rowType)
      assert(v1Converter.convertIgnoreFailure(new EqualTo("v", "{\"age\":26}")) == null)

      if (gteqSpark3_3) {
        val converter = SparkV2FilterConverter(rowType)
        def convert(predicate: String) = {
          val condition =
            sql(s"SELECT * FROM variant_filter_t WHERE $predicate").queryExecution.optimizedPlan
              .collectFirst { case f: Filter => f }
              .get
              .condition
          converter.convert(translateFilterV2(condition).get)
        }
        assert(convert("v IS NULL").isDefined)
        assert(convert("v IS NOT NULL").isDefined)
        assert(convert(s"v = $beijing").isEmpty)
        assert(convert(s"v IN ($beijing, 'x')").isEmpty)
        assert(convert("v LIKE '%Hangzhou%'").isEmpty)
      }
    }
  }

  test("Paimon Variant: read and write nested variant") {
    forEachWritePath {
      withVariantTable(
        "variant_nested_t",
        Schema.newBuilder
          .column("id", DataTypes.INT())
          .column("a", DataTypes.ARRAY(DataTypes.VARIANT()))
          .column("m", DataTypes.MAP(DataTypes.STRING(), DataTypes.VARIANT()))
          .column("s", DataTypes.ROW(DataTypes.FIELD(0, "v", DataTypes.VARIANT())))
          .build
      ) {
        sql("""
              |INSERT INTO variant_nested_t VALUES
              | (1, array('{"age":26}', null), map('k', '{"age":27}'), named_struct('v', '{"age":28}'))
              |""".stripMargin)

        checkAnswer(
          sql("SELECT a[0], a[1], m['k'], s.v FROM variant_nested_t"),
          Seq(Row("{\"age\":26}", null, "{\"age\":27}", "{\"age\":28}"))
        )
        checkAnswer(
          sql("SELECT a, m, s FROM variant_nested_t"),
          Seq(Row(Seq("{\"age\":26}", null), Map("k" -> "{\"age\":27}"), Row("{\"age\":28}")))
        )

        if (gteqSpark3_3) {
          // A variant nested inside a row is still a variant, so comparing it with a string
          // literal must not be pushed down either. An array of variants is one as well, for a
          // direct comparison as well as for membership tests of its elements.
          val converter = SparkV2FilterConverter(loadTable("variant_nested_t").rowType())
          def converted(query: String): Option[Predicate] = {
            val condition =
              sql(query).queryExecution.optimizedPlan
                .collectFirst { case f: Filter => f }
                .get
                .condition
            val sparkPredicate = translateFilterV2(condition)
              .getOrElse(throw new AssertionError(s"$query cannot be translated: $condition"))
            converter.convert(sparkPredicate)
          }

          assert(converted("SELECT * FROM variant_nested_t WHERE s.v = '{\"age\":28}'").isEmpty)
          assert(
            converted(
              "SELECT id FROM variant_nested_t WHERE array_contains(a, '{\"age\":26}')").isEmpty)
          assert(
            converted("SELECT id FROM variant_nested_t " +
              "WHERE arrays_overlap(a, array('{\"age\":26}'))").isEmpty)

          checkAnswer(
            sql("SELECT id FROM variant_nested_t WHERE array_contains(a, '{\"age\":26}')"),
            Seq(Row(1)))
          checkAnswer(
            sql(
              "SELECT id FROM variant_nested_t " +
                "WHERE arrays_overlap(array('{\"age\":99}', '{\"age\":26}'), a)"),
            Seq(Row(1)))
        }
      }
    }
  }

  test("Paimon Variant: partial update with variant") {
    withVariantTable(
      "variant_pu_t",
      Schema.newBuilder
        .column("id", DataTypes.INT())
        .column("ts", DataTypes.INT())
        .column("v", DataTypes.VARIANT())
        .primaryKey("id")
        .option("bucket", "1")
        .option("merge-engine", "partial-update")
        .option("fields.ts.sequence-group", "ts")
        .option("fields.ts.aggregate-function", "max")
        .option("write-only", "true")
        .build
    ) {
      sql("""INSERT INTO variant_pu_t VALUES (1, 1, '{"c":{"a1":1,"a2":2}}')""")
      sql("""INSERT INTO variant_pu_t VALUES (1, 2, '{"c":{"a1":3,"a2":4}}')""")
      // Only the variant column is provided for a new key. Use an explicit NULL because
      // INSERT with a partial column list is not supported before Spark 3.4.
      sql("""INSERT INTO variant_pu_t VALUES (2, NULL, '{"c":{"a1":5}}')""")

      val expected =
        Seq(Row(1, 2, "{\"c\":{\"a1\":3,\"a2\":4}}"), Row(2, null, "{\"c\":{\"a1\":5}}"))
      checkAnswer(sql("SELECT * FROM variant_pu_t ORDER BY id"), expected)

      // Compact reads and rewrites variant columns inside paimon-core.
      sql("CALL sys.compact(table => 'variant_pu_t')").collect()
      checkAnswer(sql("SELECT * FROM variant_pu_t ORDER BY id"), expected)
    }
  }

  test("Paimon Variant: writing re-parses json, so a typed value degrades to a string") {
    withVariantTable(
      "variant_typed_src_t",
      Schema.newBuilder.column("id", DataTypes.INT()).column("v", DataTypes.VARIANT()).build) {
      withVariantTable(
        "variant_typed_dst_t",
        Schema.newBuilder.column("id", DataTypes.INT()).column("v", DataTypes.VARIANT()).build) {
        // A DATE inside a variant has no json representation. Only Flink or Spark 4 can create
        // one, so build it through the Paimon API.
        val builder = new GenericVariantBuilder(false)
        builder.appendDate(LocalDate.parse("2024-01-01").toEpochDay.toInt)
        val typed: Variant = builder.result()
        writeVariantRow("variant_typed_src_t", typed)

        // A quoted string is the only json form Spark 3 can render it as.
        checkAnswer(sql("SELECT v FROM variant_typed_src_t"), Seq(Row("\"2024-01-01\"")))

        // Copying the row through Spark 3 parses that json back: the text survives, the DATE
        // does not. This is the documented Spark 3 contract, see docs variant.mdx.
        sql("INSERT INTO variant_typed_dst_t SELECT * FROM variant_typed_src_t")
        val stored = readVariantRow("variant_typed_dst_t")
        assert(stored.toJson == typed.toJson)
        assert(GenericVariantUtil.getType(typed.value(), 0) == GenericVariantUtil.Type.DATE)
        assert(GenericVariantUtil.getType(stored.value(), 0) == GenericVariantUtil.Type.STRING)
      }
    }
  }

  test("Paimon Variant: merge schema with type widening is rejected without writing data") {
    withVariantTable(
      "variant_ms_t",
      Schema.newBuilder.column("id", DataTypes.INT()).column("v", DataTypes.VARIANT()).build) {
      sql("""INSERT INTO variant_ms_t VALUES (1, '{"a":1}')""")
      val table = loadTable("variant_ms_t")
      def state = (
        table.schemaManager().latest().get().id(),
        table.snapshotManager().latestSnapshotId(),
        sql("SELECT * FROM variant_ms_t").collect().toSeq)
      val before = state

      // Spark 3 writes VARIANT as STRING, which can't be widened into the VARIANT column.
      for (explicitCast <- Seq("false", "true")) {
        withSparkSQLConf(
          "spark.paimon.write.merge-schema" -> "true",
          "spark.paimon.write.merge-schema.type-widening" -> "true",
          "spark.paimon.write.merge-schema.explicit-cast" -> explicitCast
        ) {
          assertThrows[RuntimeException] {
            sql("""INSERT INTO variant_ms_t VALUES (2, '{"a":2}')""")
          }
        }
        assert(state == before)
      }
    }
  }
}
