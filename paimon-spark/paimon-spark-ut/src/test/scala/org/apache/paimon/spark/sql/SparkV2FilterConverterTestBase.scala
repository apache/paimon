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

import org.apache.paimon.data.{BinaryString, Decimal, Timestamp}
import org.apache.paimon.predicate.{BitLengthTransform, DateAddTransform, DateDiffTransform, DateTruncTransform, DayOfWeekTransform, DayOfYearTransform, DayTransform, FieldRef, FieldTransform, HourTransform, LeafPredicate, LengthTransform, MinuteTransform, MonthTransform, NestedFieldTransform, OverlayTransform, PadTransform, PredicateBuilder, QuarterTransform, SecondTransform, Transform, TranslateTransform, WeekdayTransform, WeekTransform, YearOfWeekTransform, YearTransform}
import org.apache.paimon.spark.{PaimonSparkTestBase, SparkV2FilterConverter}
import org.apache.paimon.spark.util.shim.TypeUtils.treatPaimonTimestampTypeAsSparkTimestampType
import org.apache.paimon.table.source.DataSplit
import org.apache.paimon.types.RowType

import org.apache.spark.SparkConf
import org.apache.spark.sql.PaimonUtils.translateFilterV2
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.plans.logical.Filter
import org.apache.spark.sql.connector.expressions.filter.{And, Not, Or, Predicate => SparkPredicate}

import java.time.{LocalDate, LocalDateTime}

import scala.collection.JavaConverters._

/** Test for [[SparkV2FilterConverter]]. */
abstract class SparkV2FilterConverterTestBase extends PaimonSparkTestBase {

  // Add it to disable the automatic generation of the not null filter which impact test.
  override protected def sparkConf: SparkConf = {
    super.sparkConf.set("spark.sql.constraintPropagation.enabled", "false")
  }

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    sql("""
          |CREATE TABLE test_tbl (
          | string_col STRING,
          | byte_col BYTE,
          | short_col SHORT,
          | int_col INT,
          | long_col LONG,
          | float_col FLOAT,
          | double_col DOUBLE,
          | decimal_col DECIMAL(10, 5),
          | boolean_col BOOLEAN,
          | date_col DATE,
          | binary_col BINARY
          |) USING paimon
          |""".stripMargin)

    sql("""
          |INSERT INTO test_tbl VALUES
          |('hello', 1, 1, 1, 1, 1.0, 1.0, 12.12345, true, date('2025-01-15'), binary('b1'))
          |""".stripMargin)
    sql("""
          |INSERT INTO test_tbl VALUES
          |('world', 2, 2, 2, 2, 2.0, 2.0, 22.12345, false, date('2025-01-16'), binary('b2'))
          |""".stripMargin)
    sql("""
          |INSERT INTO test_tbl VALUES
          |('hi', 3, 3, 3, 3, 3.0, 3.0, 32.12345, false, date('2025-01-17'), binary('b3'))
          |""".stripMargin)
    sql("""
          |INSERT INTO test_tbl VALUES
          |('paimon', 4, 4, null, 4, 4.0, 4.0, 42.12345, true, date('2025-01-18'), binary('b4'))
          |""".stripMargin)
  }

  override protected def afterAll(): Unit = {
    sql("DROP TABLE IF EXISTS test_tbl")
    super.afterAll()
  }

  lazy val rowType: RowType = loadTable("test_tbl").rowType()

  lazy val builder = new PredicateBuilder(rowType)

  lazy val converter: SparkV2FilterConverter = SparkV2FilterConverter(rowType)

  test("V2Filter: legacy timestamp mapping does not push down extract") {
    if (gteqSpark3_4) {
      withTimeZone("UTC") {
        withSparkSQLConf(
          "spark.paimon.legacy-timestamp-mapping.enabled" -> "true",
          "spark.sql.session.timeZone" -> "America/Los_Angeles") {
          withTable("legacy_extract") {
            sql("""
                  |CREATE TABLE legacy_extract (id INT, ts TIMESTAMP)
                  |USING paimon PARTITIONED BY (ts)
                  |""".stripMargin)

            val legacyRowType = loadTable("legacy_extract").rowType()
            val legacyConverter = SparkV2FilterConverter(legacyRowType)
            val filter = "hour(ts) = 1"
            val condition =
              sql(s"SELECT * FROM legacy_extract WHERE $filter").queryExecution.analyzed
                .collectFirst { case f: Filter => f }
                .get
                .condition
            val sparkPredicate = translateFilterV2(condition).get
            assert(legacyConverter.convert(sparkPredicate).isEmpty)
          }
        }
      }
    }
  }

  test("V2Filter: preserve malformed UTF-8 in string literals") {
    val filter = v2Filter("string_col = CAST(X'FF78' AS STRING)")
    val expected = BinaryString.fromBytes(Array(0xff.toByte, 0x78.toByte))
    assert(converter.convert(filter).contains(builder.equal(0, expected)))
  }

  test("V2Filter: all types") {
    var filter = "string_col = 'hello'"
    var actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(builder.equal(0, BinaryString.fromString("hello"))))
    checkAnswer(sql(s"SELECT string_col from test_tbl WHERE $filter"), Seq(Row("hello")))
    assert(scanFilesCount(filter) == 1)

    filter = "byte_col = 1"
    actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(builder.equal(1, 1.toByte)))
    checkAnswer(sql(s"SELECT byte_col from test_tbl WHERE $filter"), Seq(Row(1.toByte)))
    assert(scanFilesCount(filter) == 1)

    filter = "short_col = 1"
    actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(builder.equal(2, 1.toShort)))
    checkAnswer(sql(s"SELECT short_col from test_tbl WHERE $filter"), Seq(Row(1.toShort)))
    assert(scanFilesCount(filter) == 1)

    filter = "int_col = 1"
    actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(builder.equal(3, 1)))
    checkAnswer(sql(s"SELECT int_col from test_tbl WHERE $filter"), Seq(Row(1)))
    assert(scanFilesCount(filter) == 1)

    filter = "long_col = 1"
    actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(builder.equal(4, 1L)))
    checkAnswer(sql(s"SELECT long_col from test_tbl WHERE $filter"), Seq(Row(1L)))
    assert(scanFilesCount(filter) == 1)

    filter = "float_col = 1.0"
    actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(builder.equal(5, 1.0f)))
    checkAnswer(sql(s"SELECT float_col from test_tbl WHERE $filter"), Seq(Row(1.0f)))
    assert(scanFilesCount(filter) == 1)

    filter = "double_col = 1.0"
    actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(builder.equal(6, 1.0d)))
    checkAnswer(sql(s"SELECT double_col from test_tbl WHERE $filter"), Seq(Row(1.0d)))
    assert(scanFilesCount(filter) == 1)

    filter = "decimal_col = 12.12345"
    actual = converter.convert(v2Filter(filter)).get
    assert(
      actual.equals(
        builder.equal(7, Decimal.fromBigDecimal(new java.math.BigDecimal("12.12345"), 10, 5))))
    checkAnswer(
      sql(s"SELECT decimal_col from test_tbl WHERE $filter"),
      Seq(Row(new java.math.BigDecimal("12.12345"))))
    assert(scanFilesCount(filter) == 1)

    filter = "boolean_col = true"
    actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(builder.equal(8, true)))
    checkAnswer(sql(s"SELECT boolean_col from test_tbl WHERE $filter"), Seq(Row(true), Row(true)))
    assert(scanFilesCount(filter) == 2)

    filter = "date_col = date('2025-01-15')"
    actual = converter.convert(v2Filter(filter)).get
    val localDate = LocalDate.parse("2025-01-15")
    val epochDay = localDate.toEpochDay.toInt
    assert(actual.equals(builder.equal(9, epochDay)))
    checkAnswer(
      sql(s"SELECT date_col from test_tbl WHERE $filter"),
      sql("SELECT date('2025-01-15')"))
    assert(scanFilesCount(filter) == 1)

    filter = "binary_col = binary('b1')"
    assert(converter.convert(v2Filter(filter)).isEmpty)

    checkAnswer(sql(s"SELECT binary_col from test_tbl WHERE $filter"), sql("SELECT binary('b1')"))
    assert(scanFilesCount(filter) == 4)
  }

  test("V2Filter: timestamp and timestamp_ntz") {
    withTimeZone("Asia/Shanghai") {
      withTable("ts_tbl", "ts_ntz_tbl") {
        sql("CREATE TABLE ts_tbl (ts_col TIMESTAMP) USING paimon")
        sql("INSERT INTO ts_tbl VALUES (timestamp'2025-01-15 00:00:00.123')")
        sql("INSERT INTO ts_tbl VALUES (timestamp'2025-01-16 00:00:00.123')")

        val filter1 = "ts_col = timestamp'2025-01-15 00:00:00.123'"
        val rowType1 = loadTable("ts_tbl").rowType()
        val converter1 = SparkV2FilterConverter(rowType1)
        val actual1 = converter1.convert(v2Filter(filter1, "ts_tbl")).get
        if (treatPaimonTimestampTypeAsSparkTimestampType()) {
          assert(actual1.equals(new PredicateBuilder(rowType1)
            .equal(0, Timestamp.fromLocalDateTime(LocalDateTime.parse("2025-01-15T00:00:00.123")))))
        } else {
          assert(actual1.equals(new PredicateBuilder(rowType1)
            .equal(0, Timestamp.fromLocalDateTime(LocalDateTime.parse("2025-01-14T16:00:00.123")))))
        }
        checkAnswer(
          sql(s"SELECT ts_col from ts_tbl WHERE $filter1"),
          sql("SELECT timestamp'2025-01-15 00:00:00.123'"))
        assert(scanFilesCount(filter1, "ts_tbl") == 1)

        // Spark support TIMESTAMP_NTZ since Spark 3.4
        if (gteqSpark3_4) {
          sql("CREATE TABLE ts_ntz_tbl (ts_ntz_col TIMESTAMP_NTZ) USING paimon")
          sql("INSERT INTO ts_ntz_tbl VALUES (timestamp_ntz'2025-01-15 00:00:00.123')")
          sql("INSERT INTO ts_ntz_tbl VALUES (timestamp_ntz'2025-01-16 00:00:00.123')")
          val filter2 = "ts_ntz_col = timestamp_ntz'2025-01-15 00:00:00.123'"
          val rowType2 = loadTable("ts_ntz_tbl").rowType()
          val converter2 = SparkV2FilterConverter(rowType2)
          val actual2 = converter2.convert(v2Filter(filter2, "ts_ntz_tbl")).get
          assert(actual2.equals(new PredicateBuilder(rowType2)
            .equal(0, Timestamp.fromLocalDateTime(LocalDateTime.parse("2025-01-15T00:00:00.123")))))
          checkAnswer(
            sql(s"SELECT ts_ntz_col from ts_ntz_tbl WHERE $filter2"),
            sql("SELECT timestamp_ntz'2025-01-15 00:00:00.123'"))
          assert(scanFilesCount(filter2, "ts_ntz_tbl") == 1)
        }
      }
    }
  }

  test("V2Filter: EqualTo") {
    val filter = "int_col = 1"
    val actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(builder.equal(3, 1)))
    checkAnswer(sql(s"SELECT int_col from test_tbl WHERE $filter ORDER BY int_col"), Seq(Row(1)))
    assert(scanFilesCount(filter) == 1)
  }

  test("V2Filter: EqualTo NaN") {
    sql("CREATE TABLE nan_tbl (id INT, f FLOAT, d DOUBLE) USING paimon")
    // Separate files so finite-range stats would incorrectly prune the NaN file under equal(NaN).
    sql("INSERT INTO nan_tbl VALUES (1, 1.0, 1.0)")
    sql("INSERT INTO nan_tbl VALUES (2, CAST('NaN' AS FLOAT), CAST('NaN' AS DOUBLE))")
    sql("INSERT INTO nan_tbl VALUES (3, 3.0, 3.0)")

    val nanRowType = loadTable("nan_tbl").rowType()
    val nanBuilder = new PredicateBuilder(nanRowType)
    val nanConverter = SparkV2FilterConverter(nanRowType)

    var filter = "f = CAST('NaN' AS FLOAT)"
    var actual = nanConverter.convert(v2Filter(filter, "nan_tbl")).get
    assert(actual.equals(nanBuilder.isNaN(1)))
    checkAnswer(sql(s"SELECT id FROM nan_tbl WHERE $filter"), Seq(Row(2)))
    assert(scanFilesCount(filter, "nan_tbl") >= 1)

    filter = "d = CAST('NaN' AS DOUBLE)"
    actual = nanConverter.convert(v2Filter(filter, "nan_tbl")).get
    assert(actual.equals(nanBuilder.isNaN(2)))
    checkAnswer(sql(s"SELECT id FROM nan_tbl WHERE $filter"), Seq(Row(2)))
    assert(scanFilesCount(filter, "nan_tbl") >= 1)

    // Non-NaN equality is unchanged.
    filter = "f = 1.0"
    actual = nanConverter.convert(v2Filter(filter, "nan_tbl")).get
    assert(actual.equals(nanBuilder.equal(1, 1.0f)))
    checkAnswer(sql(s"SELECT id FROM nan_tbl WHERE $filter"), Seq(Row(1)))

    sql("DROP TABLE IF EXISTS nan_tbl")
  }

  test("V2Filter: EqualNullSafe NaN") {
    sql("CREATE TABLE nan_tbl (id INT, f FLOAT, d DOUBLE) USING paimon")
    sql("INSERT INTO nan_tbl VALUES (1, 1.0, 1.0)")
    sql("INSERT INTO nan_tbl VALUES (2, CAST('NaN' AS FLOAT), CAST('NaN' AS DOUBLE))")
    sql("INSERT INTO nan_tbl VALUES (3, 3.0, 3.0)")

    val nanRowType = loadTable("nan_tbl").rowType()
    val nanBuilder = new PredicateBuilder(nanRowType)
    val nanConverter = SparkV2FilterConverter(nanRowType)

    var filter = "f <=> CAST('NaN' AS FLOAT)"
    var actual = nanConverter.convert(v2Filter(filter, "nan_tbl")).get
    assert(actual.equals(nanBuilder.isNaN(1)))
    checkAnswer(sql(s"SELECT id FROM nan_tbl WHERE $filter"), Seq(Row(2)))
    assert(scanFilesCount(filter, "nan_tbl") >= 1)

    filter = "d <=> CAST('NaN' AS DOUBLE)"
    actual = nanConverter.convert(v2Filter(filter, "nan_tbl")).get
    assert(actual.equals(nanBuilder.isNaN(2)))
    checkAnswer(sql(s"SELECT id FROM nan_tbl WHERE $filter"), Seq(Row(2)))
    assert(scanFilesCount(filter, "nan_tbl") >= 1)

    sql("DROP TABLE IF EXISTS nan_tbl")
  }

  test("V2Filter: EqualNullSafe") {
    var filter = "int_col <=> 1"
    var actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(PredicateBuilder.and(builder.isNotNull(3), builder.equal(3, 1))))
    checkAnswer(sql(s"SELECT int_col from test_tbl WHERE $filter ORDER BY int_col"), Seq(Row(1)))
    assert(scanFilesCount(filter) == 1)

    filter = "int_col <=> null"
    actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(builder.isNull(3)))
    checkAnswer(sql(s"SELECT int_col from test_tbl WHERE $filter ORDER BY int_col"), Seq(Row(null)))
    assert(scanFilesCount(filter) == 1)
  }

  test("V2Filter: GreaterThan") {
    val filter = "int_col > 2"
    val actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(builder.greaterThan(3, 2)))
    checkAnswer(sql(s"SELECT int_col from test_tbl WHERE $filter ORDER BY int_col"), Seq(Row(3)))
    assert(scanFilesCount(filter) == 1)
  }

  test("V2Filter: GreaterThanOrEqual") {
    val filter = "int_col >= 2"
    val actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(builder.greaterOrEqual(3, 2)))
    checkAnswer(
      sql(s"SELECT int_col from test_tbl WHERE $filter ORDER BY int_col"),
      Seq(Row(2), Row(3)))
    assert(scanFilesCount(filter) == 2)
  }

  test("V2Filter: LessThan") {
    val filter = "int_col < 2"
    val actual = converter.convert(v2Filter("int_col < 2")).get
    assert(actual.equals(builder.lessThan(3, 2)))
    checkAnswer(sql(s"SELECT int_col from test_tbl WHERE $filter ORDER BY int_col"), Seq(Row(1)))
    assert(scanFilesCount(filter) == 1)
  }

  test("V2Filter: LessThanOrEqual") {
    val filter = "int_col <= 2"
    val actual = converter.convert(v2Filter("int_col <= 2")).get
    assert(actual.equals(builder.lessOrEqual(3, 2)))
    checkAnswer(
      sql(s"SELECT int_col from test_tbl WHERE $filter ORDER BY int_col "),
      Seq(Row(1), Row(2)))
    assert(scanFilesCount(filter) == 2)
  }

  test("V2Filter: In") {
    val filter = "int_col IN (1, 2)"
    val actual = converter.convert(v2Filter("int_col IN (1, 2)")).get
    assert(actual.equals(builder.in(3, List(1, 2).map(_.asInstanceOf[AnyRef]).asJava)))
    checkAnswer(
      sql(s"SELECT int_col from test_tbl WHERE $filter ORDER BY int_col"),
      Seq(Row(1), Row(2)))
    assert(scanFilesCount(filter) == 2)
  }

  test("V2Filter: IsNull") {
    val filter = "int_col IS NULL"
    val actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(builder.isNull(3)))
    checkAnswer(sql(s"SELECT int_col from test_tbl WHERE $filter ORDER BY int_col"), Seq(Row(null)))
    assert(scanFilesCount(filter) == 1)
  }

  test("V2Filter: IsNotNull") {
    val filter = "int_col IS NOT NULL"
    val actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(builder.isNotNull(3)))
    checkAnswer(
      sql(s"SELECT int_col from test_tbl WHERE $filter ORDER BY int_col"),
      Seq(Row(1), Row(2), Row(3)))
    assert(scanFilesCount(filter) == 3)
  }

  test("V2Filter: And") {
    val filter = "int_col > 1 AND int_col < 3"
    val actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(PredicateBuilder.and(builder.greaterThan(3, 1), builder.lessThan(3, 3))))
    checkAnswer(sql(s"SELECT int_col from test_tbl WHERE $filter ORDER BY int_col"), Seq(Row(2)))
    assert(scanFilesCount(filter) == 1)
  }

  test("V2Filter: Or") {
    val filter = "int_col > 2 OR int_col IS NULL"
    val actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(PredicateBuilder.or(builder.greaterThan(3, 2), builder.isNull(3))))
    checkAnswer(
      sql(s"SELECT int_col from test_tbl WHERE $filter ORDER BY int_col"),
      Seq(Row(null), Row(3)))
    assert(scanFilesCount(filter) == 2)
  }

  test("V2Filter: Not") {
    val filter = "NOT (int_col > 2)"
    val actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(builder.greaterThan(3, 2).negate().get()))
    checkAnswer(
      sql(s"SELECT int_col from test_tbl WHERE $filter ORDER BY int_col"),
      Seq(Row(1), Row(2)))
    assert(scanFilesCount(filter) == 2)
  }

  test("V2Filter: NotEqual") {
    val filter = "int_col <> 1"
    val actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(builder.notEqual(3, 1)))
    checkAnswer(
      sql(s"SELECT int_col from test_tbl WHERE $filter ORDER BY int_col"),
      Seq(Row(2), Row(3)))
    assert(scanFilesCount(filter) == 2)
  }

  test("V2Filter: CharLength") {
    if (gteqSpark3_4) {
      val filter = "char_length(string_col) = 2"
      val transform = new LengthTransform(
        List[Object](new FieldRef(0, "string_col", rowType.getTypeAt(0))).asJava)
      val actual = converter.convert(v2Filter(filter)).get
      assert(actual.equals(builder.equal(transform, 2)))
      checkAnswer(sql(s"SELECT string_col from test_tbl WHERE $filter"), Seq(Row("hi")))
      // CHAR_LENGTH cannot prune files by column stats.
      assert(scanFilesCount(filter) == 4)
    }
  }

  test("V2Filter: remaining Spark string scalar expressions") {
    if (gteqSpark3_4) {
      val stringFieldRef = new FieldRef(0, "string_col", rowType.getTypeAt(0))
      val specs: Seq[(String, Transform, Object, Seq[Row])] = Seq(
        (
          "bit_length(string_col) = 16",
          new BitLengthTransform(List[Object](stringFieldRef).asJava),
          Int.box(16),
          Seq(Row("hi"))),
        (
          "translate(string_col, 'hel', 'xyz') = 'xyzzo'",
          new TranslateTransform(
            List[Object](
              stringFieldRef,
              BinaryString.fromString("hel"),
              BinaryString.fromString("xyz")).asJava),
          BinaryString.fromString("xyzzo"),
          Seq(Row("hello"))),
        (
          "overlay(string_col, 'XX', 2, 2) = 'hXXlo'",
          new OverlayTransform(
            List[Object](
              stringFieldRef,
              BinaryString.fromString("XX"),
              Int.box(2),
              Int.box(2)).asJava),
          BinaryString.fromString("hXXlo"),
          Seq(Row("hello")))
      )
      specs.foreach {
        case (filter, transform, expectedValue, expectedRows) =>
          assert(
            converter.convert(v2Filter(filter)).contains(builder.equal(transform, expectedValue)),
            filter)
          checkAnswer(
            sql(s"SELECT string_col FROM test_tbl WHERE $filter ORDER BY string_col"),
            expectedRows)
      }
    }
  }

  test("V2Filter: Spark 4.1 pad expressions") {
    if (gteqSpark4_1) {
      val stringFieldRef = new FieldRef(0, "string_col", rowType.getTypeAt(0))
      Seq(
        (
          "lpad(string_col, 7, '_') = '__hello'",
          PadTransform.Direction.LEFT,
          BinaryString.fromString("__hello"),
          Seq(Row("hello"))),
        (
          "rpad(string_col, 7, '_') = 'hello__'",
          PadTransform.Direction.RIGHT,
          BinaryString.fromString("hello__"),
          Seq(Row("hello")))
      ).foreach {
        case (filter, direction, expectedValue, expectedRows) =>
          val transform = new PadTransform(
            List[Object](stringFieldRef, Int.box(7), BinaryString.fromString("_")).asJava,
            direction)
          assert(
            converter.convert(v2Filter(filter)).contains(builder.equal(transform, expectedValue)),
            filter)
          checkAnswer(
            sql(s"SELECT string_col FROM test_tbl WHERE $filter ORDER BY string_col"),
            expectedRows)
      }
    }
  }

  test("V2Filter: Year, Month and Day") {
    if (gteqSpark3_4) {
      val dateFieldRef = new FieldRef(9, "date_col", rowType.getTypeAt(9))

      var filter = "year(date_col) = 2025"
      var actual = converter.convert(v2Filter(filter)).get
      assert(actual.equals(builder.equal(new YearTransform(dateFieldRef), 2025)))
      checkAnswer(
        sql(s"SELECT date_col from test_tbl WHERE $filter"),
        sql("SELECT date_col from test_tbl"))
      // Extracted fields cannot prune files by column stats.
      assert(scanFilesCount(filter) == 4)

      filter = "month(date_col) = 1"
      actual = converter.convert(v2Filter(filter)).get
      assert(actual.equals(builder.equal(new MonthTransform(dateFieldRef), 1)))
      checkAnswer(
        sql(s"SELECT date_col from test_tbl WHERE $filter"),
        sql("SELECT date_col from test_tbl"))
      assert(scanFilesCount(filter) == 4)

      filter = "day(date_col) = 15"
      actual = converter.convert(v2Filter(filter)).get
      assert(actual.equals(builder.equal(new DayTransform(dateFieldRef), 15)))
      checkAnswer(
        sql(s"SELECT date_col from test_tbl WHERE $filter"),
        sql("SELECT date('2025-01-15')"))
      assert(scanFilesCount(filter) == 4)
    }
  }

  test("V2Filter: Hour, Minute and Second") {
    if (gteqSpark3_4) {
      withTable("extract_tbl", "extract_ltz_tbl") {
        sql("CREATE TABLE extract_tbl (ts_col TIMESTAMP_NTZ) USING paimon")
        sql("INSERT INTO extract_tbl VALUES (timestamp_ntz'2025-01-15 01:02:03')")
        sql("INSERT INTO extract_tbl VALUES (timestamp_ntz'2025-01-16 04:05:06')")

        val ntzRowType = loadTable("extract_tbl").rowType()
        val ntzBuilder = new PredicateBuilder(ntzRowType)
        val ntzConverter = SparkV2FilterConverter(ntzRowType)
        val tsFieldRef = new FieldRef(0, "ts_col", ntzRowType.getTypeAt(0))

        var filter = "hour(ts_col) = 1"
        var actual = ntzConverter.convert(v2Filter(filter, "extract_tbl")).get
        assert(actual.equals(ntzBuilder.equal(new HourTransform(tsFieldRef), 1)))
        checkAnswer(
          sql(s"SELECT ts_col from extract_tbl WHERE $filter"),
          sql("SELECT timestamp_ntz'2025-01-15 01:02:03'"))
        assert(scanFilesCount(filter, "extract_tbl") == 2)

        filter = "minute(ts_col) = 2"
        actual = ntzConverter.convert(v2Filter(filter, "extract_tbl")).get
        assert(actual.equals(ntzBuilder.equal(new MinuteTransform(tsFieldRef), 2)))
        checkAnswer(
          sql(s"SELECT ts_col from extract_tbl WHERE $filter"),
          sql("SELECT timestamp_ntz'2025-01-15 01:02:03'"))
        assert(scanFilesCount(filter, "extract_tbl") == 2)

        filter = "second(ts_col) = 3"
        actual = ntzConverter.convert(v2Filter(filter, "extract_tbl")).get
        assert(actual.equals(ntzBuilder.equal(new SecondTransform(tsFieldRef), 3)))
        checkAnswer(
          sql(s"SELECT ts_col from extract_tbl WHERE $filter"),
          sql("SELECT timestamp_ntz'2025-01-15 01:02:03'"))
        assert(scanFilesCount(filter, "extract_tbl") == 2)

        // Spark TIMESTAMP maps to a Paimon local-time-zone timestamp by default, which the
        // date/time extract transforms do not support, so the conversion degrades.
        sql("CREATE TABLE extract_ltz_tbl (ts_col TIMESTAMP) USING paimon")
        val ltzRowType = loadTable("extract_ltz_tbl").rowType()
        val ltzConverter = SparkV2FilterConverter(ltzRowType)
        assert(ltzConverter.convert(v2Filter("hour(ts_col) = 1", "extract_ltz_tbl")).isEmpty)
      }
    }
  }

  test("V2Filter: remaining date fields") {
    if (gteqSpark3_4) {
      val dateFieldRef = new FieldRef(9, "date_col", rowType.getTypeAt(9))
      val specs: Seq[(String, Transform, Object, Int)] = Seq(
        ("quarter(date_col) = 1", new QuarterTransform(dateFieldRef), Int.box(1), 4),
        ("dayofweek(date_col) = 4", new DayOfWeekTransform(dateFieldRef), Int.box(4), 1),
        ("weekday(date_col) = 2", new WeekdayTransform(dateFieldRef), Int.box(2), 1),
        ("dayofyear(date_col) = 15", new DayOfYearTransform(dateFieldRef), Int.box(15), 1),
        ("weekofyear(date_col) = 3", new WeekTransform(dateFieldRef), Int.box(3), 4),
        (
          "extract(YEAROFWEEK FROM date_col) = 2025",
          new YearOfWeekTransform(dateFieldRef),
          Int.box(2025),
          4)
      )
      specs.foreach {
        case (filter, transform, expectedValue, expectedCount) =>
          assert(
            converter.convert(v2Filter(filter)).contains(builder.equal(transform, expectedValue)),
            filter)
          assert(sql(s"SELECT date_col FROM test_tbl WHERE $filter").count() == expectedCount)
      }
    }
  }

  test("V2Filter: date scalar expressions") {
    if (gteqSpark3_4) {
      val dateFieldRef = new FieldRef(9, "date_col", rowType.getTypeAt(9))
      val specs: Seq[(String, Transform, Object, String)] = Seq(
        (
          "date_add(date_col, 1) = date('2025-01-16')",
          new DateAddTransform(List[Object](dateFieldRef, Int.box(1)).asJava),
          Int.box(LocalDate.parse("2025-01-16").toEpochDay.toInt),
          "SELECT date('2025-01-15')"),
        (
          "datediff(date_col, date('2025-01-01')) = 14",
          new DateDiffTransform(
            List[Object](
              dateFieldRef,
              Int.box(LocalDate.parse("2025-01-01").toEpochDay.toInt)).asJava),
          Int.box(14),
          "SELECT date('2025-01-15')"),
        (
          "trunc(date_col, 'MONTH') = date('2025-01-01')",
          new DateTruncTransform(
            List[Object](dateFieldRef, BinaryString.fromString("MONTH")).asJava),
          Int.box(LocalDate.parse("2025-01-01").toEpochDay.toInt),
          "SELECT date_col FROM test_tbl ORDER BY date_col")
      )
      specs.foreach {
        case (filter, transform, expectedValue, expectedSql) =>
          assert(
            converter.convert(v2Filter(filter)).contains(builder.equal(transform, expectedValue)),
            filter)
          checkAnswer(
            sql(s"SELECT date_col FROM test_tbl WHERE $filter ORDER BY date_col"),
            sql(expectedSql))
      }
    }
  }

  test("V2Filter: StartWith") {
    val filter = "string_col LIKE 'h%'"
    val actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(builder.startsWith(0, BinaryString.fromString("h"))))
    checkAnswer(
      sql(s"SELECT string_col from test_tbl WHERE $filter ORDER BY string_col"),
      Seq(Row("hello"), Row("hi")))
    assert(scanFilesCount(filter) == 2)
  }

  test("V2Filter: EndWith") {
    val filter = "string_col LIKE '%o'"
    val actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(builder.endsWith(0, BinaryString.fromString("o"))))
    checkAnswer(
      sql(s"SELECT string_col from test_tbl WHERE $filter ORDER BY string_col"),
      Seq(Row("hello")))
    // EndWith does not have file skipping effect now.
    assert(scanFilesCount(filter) == 4)
  }

  test("V2Filter: Contains") {
    val filter = "string_col LIKE '%e%'"
    val actual = converter.convert(v2Filter(filter)).get
    assert(actual.equals(builder.contains(0, BinaryString.fromString("e"))))
    checkAnswer(
      sql(s"SELECT string_col from test_tbl WHERE $filter ORDER BY string_col"),
      Seq(Row("hello")))
    // Contains does not have file skipping effect now.
    assert(scanFilesCount(filter) == 4)
  }

  test("V2Filter: Not string predicates") {
    Seq(
      (
        "string_col NOT LIKE 'h%'",
        builder.startsWith(0, BinaryString.fromString("h")).negate().get(),
        Seq(Row("paimon"), Row("world"))),
      (
        "string_col NOT LIKE '%d'",
        builder.endsWith(0, BinaryString.fromString("d")).negate().get(),
        Seq(Row("hello"), Row("hi"), Row("paimon"))),
      (
        "string_col NOT LIKE '%orl%'",
        builder.contains(0, BinaryString.fromString("orl")).negate().get(),
        Seq(Row("hello"), Row("hi"), Row("paimon")))
    ).foreach {
      case (filter, expectedPredicate, expectedRows) =>
        assert(converter.convert(v2Filter(filter)).contains(expectedPredicate))
        checkAnswer(
          sql(s"SELECT string_col from test_tbl WHERE $filter ORDER BY string_col"),
          expectedRows)
    }
  }

  private def paimonAlwaysTrue: org.apache.paimon.predicate.Predicate =
    PredicateBuilder.alwaysTrue()

  private def paimonAlwaysFalse: org.apache.paimon.predicate.Predicate =
    PredicateBuilder.alwaysFalse()

  test("V2Filter: AlwaysTrue") {
    val sparkAlwaysTrue =
      new SparkPredicate(
        "ALWAYS_TRUE",
        Array.empty[org.apache.spark.sql.connector.expressions.Expression])
    val actual = converter.convert(sparkAlwaysTrue).get
    assert(actual.equals(paimonAlwaysTrue))
  }

  test("V2Filter: AlwaysFalse") {
    val sparkAlwaysFalse =
      new SparkPredicate(
        "ALWAYS_FALSE",
        Array.empty[org.apache.spark.sql.connector.expressions.Expression])
    val actual = converter.convert(sparkAlwaysFalse).get
    assert(actual.equals(paimonAlwaysFalse))
  }

  test("V2Filter: NOT AlwaysTrue") {
    val sparkAlwaysTrue =
      new SparkPredicate(
        "ALWAYS_TRUE",
        Array.empty[org.apache.spark.sql.connector.expressions.Expression])
    val sparkNotAlwaysTrue = new Not(sparkAlwaysTrue)
    val actual = converter.convert(sparkNotAlwaysTrue).get
    assert(actual.equals(paimonAlwaysFalse))
  }

  test("V2Filter: NOT AlwaysFalse") {
    val sparkAlwaysFalse =
      new SparkPredicate(
        "ALWAYS_FALSE",
        Array.empty[org.apache.spark.sql.connector.expressions.Expression])
    val sparkNotAlwaysFalse = new Not(sparkAlwaysFalse)
    val actual = converter.convert(sparkNotAlwaysFalse).get
    assert(actual.equals(paimonAlwaysTrue))
  }

  test("V2Filter: AND with AlwaysTrue") {
    val sparkAlwaysTrue =
      new SparkPredicate(
        "ALWAYS_TRUE",
        Array.empty[org.apache.spark.sql.connector.expressions.Expression])
    val intGt2 = v2Filter("int_col > 2")
    val sparkAnd = new And(sparkAlwaysTrue, intGt2)
    val actual = converter.convert(sparkAnd).get
    assert(actual.equals(PredicateBuilder.and(paimonAlwaysTrue, builder.greaterThan(3, 2))))
  }

  test("V2Filter: OR with AlwaysFalse") {
    val sparkAlwaysFalse =
      new SparkPredicate(
        "ALWAYS_FALSE",
        Array.empty[org.apache.spark.sql.connector.expressions.Expression])
    val intGt2 = v2Filter("int_col > 2")
    val sparkOr = new Or(sparkAlwaysFalse, intGt2)
    val actual = converter.convert(sparkOr).get
    assert(actual.equals(PredicateBuilder.or(paimonAlwaysFalse, builder.greaterThan(3, 2))))
  }

  test("V2Filter: performance - OR(AlwaysFalse, int_col = 1) enables file skipping") {
    // Before: OR(ALWAYS_FALSE, int_col = 1) conversion fails entirely -> no pushdown -> 4 files
    // After:  OR(ALWAYS_FALSE, int_col = 1) converts correctly -> pushdown -> 1 file
    val sparkAlwaysFalse =
      new SparkPredicate(
        "ALWAYS_FALSE",
        Array.empty[org.apache.spark.sql.connector.expressions.Expression])
    val intEq1 = v2Filter("int_col = 1")
    val sparkOr = new Or(sparkAlwaysFalse, intEq1)
    val paimonPredicate = converter.convert(sparkOr).get

    val filesScanned = scanFilesWithPredicate(paimonPredicate)
    // Only 1 file should be scanned (the one containing int_col = 1)
    assert(filesScanned == 1, s"Expected 1 file but scanned $filesScanned files")
  }

  test("V2Filter: performance - AND(AlwaysTrue, int_col > 2) enables file skipping") {
    // Before: AND(ALWAYS_TRUE, int_col > 2) conversion fails entirely -> no pushdown -> 4 files
    // After:  AND(ALWAYS_TRUE, int_col > 2) converts correctly -> pushdown -> 1 file
    val sparkAlwaysTrue =
      new SparkPredicate(
        "ALWAYS_TRUE",
        Array.empty[org.apache.spark.sql.connector.expressions.Expression])
    val intGt2 = v2Filter("int_col > 2")
    val sparkAnd = new And(sparkAlwaysTrue, intGt2)
    val paimonPredicate = converter.convert(sparkAnd).get

    val filesScanned = scanFilesWithPredicate(paimonPredicate)
    // Only 1 file should be scanned (the one containing int_col = 3)
    assert(filesScanned == 1, s"Expected 1 file but scanned $filesScanned files")
  }

  test("V2Filter: performance - pure AlwaysFalse achieves zero I/O") {
    // AlwaysFalse alone should skip all data files -> 0 files scanned
    val sparkAlwaysFalse =
      new SparkPredicate(
        "ALWAYS_FALSE",
        Array.empty[org.apache.spark.sql.connector.expressions.Expression])
    val paimonPredicate = converter.convert(sparkAlwaysFalse).get

    val filesScanned = scanFilesWithPredicate(paimonPredicate)
    assert(filesScanned == 0, s"Expected 0 files but scanned $filesScanned files")
  }

  test("V2Filter: performance - AND(AlwaysFalse, int_col = 1) achieves zero I/O") {
    // AND with AlwaysFalse should result in zero files no matter what the other predicate is
    val sparkAlwaysFalse =
      new SparkPredicate(
        "ALWAYS_FALSE",
        Array.empty[org.apache.spark.sql.connector.expressions.Expression])
    val intEq1 = v2Filter("int_col = 1")
    val sparkAnd = new And(sparkAlwaysFalse, intEq1)
    val paimonPredicate = converter.convert(sparkAnd).get

    val filesScanned = scanFilesWithPredicate(paimonPredicate)
    assert(filesScanned == 0, s"Expected 0 files but scanned $filesScanned files")
  }

  test("V2Filter: performance - NOT(AlwaysTrue) achieves zero I/O") {
    // NOT(ALWAYS_TRUE) = ALWAYS_FALSE -> 0 files scanned
    val sparkAlwaysTrue =
      new SparkPredicate(
        "ALWAYS_TRUE",
        Array.empty[org.apache.spark.sql.connector.expressions.Expression])
    val sparkNot = new Not(sparkAlwaysTrue)
    val paimonPredicate = converter.convert(sparkNot).get

    val filesScanned = scanFilesWithPredicate(paimonPredicate)
    assert(filesScanned == 0, s"Expected 0 files but scanned $filesScanned files")
  }

  test("V2Filter: performance - OR(AlwaysTrue, int_col = 1) scans all files") {
    // OR with AlwaysTrue means everything matches -> all files scanned
    val sparkAlwaysTrue =
      new SparkPredicate(
        "ALWAYS_TRUE",
        Array.empty[org.apache.spark.sql.connector.expressions.Expression])
    val intEq1 = v2Filter("int_col = 1")
    val sparkOr = new Or(sparkAlwaysTrue, intEq1)
    val paimonPredicate = converter.convert(sparkOr).get

    val filesScanned = scanFilesWithPredicate(paimonPredicate)
    // All 4 files should be scanned because AlwaysTrue in OR matches everything
    assert(filesScanned == 4, s"Expected 4 files but scanned $filesScanned files")
  }

  test("V2Filter: nested field") {
    withTable("nested_tbl") {
      sql("""
            |CREATE TABLE nested_tbl (
            | id INT,
            | info STRUCT<uid: INT, addr: STRUCT<city: STRING, zip: STRING>>
            |) USING paimon
            |""".stripMargin)
      sql("INSERT INTO nested_tbl VALUES (1, struct(10, struct('Beijing', '100080')))")
      sql("INSERT INTO nested_tbl VALUES (2, struct(20, struct('Shanghai', '200000')))")

      val nestedConverter = SparkV2FilterConverter(loadTable("nested_tbl").rowType())

      Seq("info.uid = 10" -> "info.uid", "info.addr.city = 'Beijing'" -> "info.addr.city")
        .foreach {
          case (filter, expectedName) =>
            val predicate =
              nestedConverter
                .convert(v2Filter(filter, "nested_tbl"))
                .get
                .asInstanceOf[LeafPredicate]
            val transform = predicate.transform().asInstanceOf[NestedFieldTransform]
            assert(transform.fieldName() == expectedName)
            // no FieldRef is handed out, so nothing mistakes this for a top-level column
            assert(!predicate.fieldRefOptional().isPresent)
            // the enclosing column is what field-name based rewrites see
            assert(predicate.fieldNames().asScala == Seq("info"))

            checkAnswer(sql(s"SELECT id FROM nested_tbl WHERE $filter"), Seq(Row(1)))
            assert(
              getPaimonScan(s"SELECT * FROM nested_tbl WHERE $filter").pushedDataFilters
                .exists(_.toString.contains(expectedName)))
        }

      // a nested field still reads correctly alongside a projection of a sibling field
      checkAnswer(
        sql("SELECT info.addr.zip FROM nested_tbl WHERE info.addr.city = 'Shanghai'"),
        Seq(Row("200000")))
    }
  }

  test("V2Filter: a top-level column whose name contains a dot") {
    withTable("dotted_tbl") {
      sql("CREATE TABLE dotted_tbl (id INT, `a.b` STRING) USING paimon")

      val dottedConverter = SparkV2FilterConverter(loadTable("dotted_tbl").rowType())
      val predicate = dottedConverter
        .convert(v2Filter("`a.b` = 'x'", "dotted_tbl"))
        .get
        .asInstanceOf[LeafPredicate]

      // resolves as the flat column it is, not as a path into a struct named "a"
      assert(predicate.transform().isInstanceOf[FieldTransform])
      assert(predicate.fieldNames().asScala == Seq("a.b"))
    }
  }

  private def v2Filter(str: String, tableName: String = "test_tbl"): SparkPredicate = {
    val condition = sql(s"SELECT * FROM $tableName WHERE $str").queryExecution.optimizedPlan
      .collectFirst { case f: Filter => f }
      .get
      .condition
    translateFilterV2(condition).get
  }

  private def scanFilesCount(str: String, tableName: String = "test_tbl"): Int = {
    getPaimonScan(s"SELECT * FROM $tableName WHERE $str").inputPartitions
      .flatMap(_.splits)
      .map(_.asInstanceOf[DataSplit].dataFiles().size())
      .sum
  }

  /** Use Paimon ReadBuilder to count how many data files would be scanned for a given predicate. */
  private def scanFilesWithPredicate(
      predicate: org.apache.paimon.predicate.Predicate,
      tableName: String = "test_tbl"): Int = {
    loadTable(tableName)
      .newReadBuilder()
      .withFilter(predicate)
      .newScan()
      .plan()
      .splits()
      .asScala
      .map(_.asInstanceOf[DataSplit].dataFiles().size())
      .sum
  }
}
