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
import org.apache.paimon.schema.SchemaChange
import org.apache.paimon.spark.PaimonSparkTestBase

import org.apache.spark.sql.Row

class DefaultValueTest extends PaimonSparkTestBase {

  test("Default Value: MAP TYPE") {
    withTable("t") {
      spark.sql("""CREATE TABLE IF NOT EXISTS t (
                  |  id BIGINT NOT NULL,
                  |  col1 MAP<INT, DOUBLE> DEFAULT NULL,
                  |  col2 MAP<INT, DOUBLE> DEFAULT map(),
                  |  col3 MAP<INT, DOUBLE> DEFAULT map(99, 99.99D)
                  |) using paimon;
                  |""".stripMargin)

      spark.sql("""
                  |INSERT INTO t VALUES
                  |  (1, map(1, 1.1), map(2, 2.2), map(3, 3.3)),
                  |  (2, null, map(5, 5.5), map(6, 6.6)),
                  |  (3, map(7, 7.7), null, map(9, 9.9)),
                  |  (4, map(10, 10.1), map(11, 11.11), null),
                  |  (5, null, null, null)
                  |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM t ORDER BY id"),
        Row(1, Map(1 -> 1.1), Map(2 -> 2.2), Map(3 -> 3.3))
          :: Row(2, null, Map(5 -> 5.5), Map(6 -> 6.6))
          :: Row(3, Map(7 -> 7.7), Map(), Map(9 -> 9.9))
          :: Row(4, Map(10 -> 10.1), Map(11 -> 11.11), Map(99 -> 99.99))
          :: Row(5, null, Map(), Map(99 -> 99.99))
          :: Nil
      )
    }
  }

  test("Default Value: map type with string element") {
    withTable("t") {
      spark.sql("""CREATE TABLE IF NOT EXISTS t (
                  |  id BIGINT NOT NULL,
                  |  col1 MAP<BIGINT, STRING> DEFAULT NULL,
                  |  col2 MAP<BIGINT, STRING> DEFAULT map(),
                  |  col3 MAP<BIGINT, STRING> DEFAULT map(9999, "hello")
                  |) using paimon;
                  |""".stripMargin)

      spark.sql("""
                  |INSERT INTO t VALUES
                  |  (1, map(1, "a", 11, "aa"), map(2, "b"), map(3, "c")),
                  |  (2, null, map(5, "e", 55, "ee"), map(6, "f")),
                  |  (3, map(7, "g"), null, map(9, "i", 99, "ii")),
                  |  (4, map(10, "j"), map(11, "k"), null),
                  |  (5, null, null, map(15, "o")),
                  |  (6, null, map(17, "q"), null),
                  |  (7, map(19, "r"), null, null),
                  |  (8, null, null, null)
                  |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM t ORDER BY id"),
        Row(1, Map(1 -> "a", 11 -> "aa"), Map(2 -> "b"), Map(3 -> "c"))
          :: Row(2, null, Map(5 -> "e", 55 -> "ee"), Map(6 -> "f"))
          :: Row(3, Map(7 -> "g"), Map(), Map(9 -> "i", 99 -> "ii"))
          :: Row(4, Map(10 -> "j"), Map(11 -> "k"), Map(9999 -> "hello"))
          :: Row(5, null, Map(), Map(15 -> "o"))
          :: Row(6, null, Map(17 -> "q"), Map(9999 -> "hello"))
          :: Row(7, Map(19 -> "r"), Map(), Map(9999 -> "hello"))
          :: Row(8, null, Map(), Map(9999 -> "hello"))
          :: Nil
      )
    }
  }

  test("Default Value: complex types with NULL") {
    withTable("t") {
      sql("""CREATE TABLE t (
            |  id INT,
            |  a ARRAY<INT> DEFAULT ARRAY(1, NULL),
            |  m MAP<INT, INT> DEFAULT MAP(1, NULL),
            |  s STRUCT<x: INT, y: INT> DEFAULT STRUCT(1, NULL),
            |  str ARRAY<STRING> DEFAULT ARRAY(NULL),
            |  na ARRAY<INT> DEFAULT NULL,
            |  ns STRUCT<x: INT> DEFAULT NULL
            |)
            |""".stripMargin)
      sql("INSERT INTO t (id) VALUES (1)")
      // an explicit null is replaced by the default on write
      sql("INSERT INTO t VALUES (2, null, null, null, null, null, null)")
      val expected = Seq(Seq(1, null), Map(1 -> null), Row(1, null), Seq(null), null, null)
      checkAnswer(
        sql("SELECT * FROM t ORDER BY id"),
        Seq(Row(1 +: expected: _*), Row(2 +: expected: _*)))

      sql("ALTER TABLE t ALTER COLUMN a SET DEFAULT ARRAY(NULL, 2)")
      sql("INSERT INTO t (id, a) VALUES (3, null)")
      checkAnswer(sql("SELECT a FROM t WHERE id = 3"), Seq(Row(Seq(null, 2))))
    }
  }

  test("Default Value: string and NULL elements in complex types") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, a ARRAY<STRING> DEFAULT ARRAY('NULL', NULL))")
      sql("INSERT INTO t (id) VALUES (1)")
      sql("ALTER TABLE t ALTER COLUMN a SET DEFAULT ARRAY('tag', NULL)")
      sql("INSERT INTO t (id) VALUES (2)")
      checkAnswer(
        sql("SELECT id, a FROM t ORDER BY id"),
        Seq(Row(1, Seq("NULL", null)), Row(2, Seq("tag", null))))
    }

    withTable("t") {
      sql("""CREATE TABLE t (
            |  id INT,
            |  m MAP<STRING, STRING> DEFAULT MAP('NULL', NULL, 'null', 'v'),
            |  s STRUCT<x: STRING, y: STRING, z: INT> DEFAULT STRUCT('NULL', NULL, 1),
            |  n ARRAY<STRUCT<k: STRING, v: ARRAY<STRING>>>
            |    DEFAULT ARRAY(STRUCT('a, (b', ARRAY('NULL', NULL)), NULL)
            |)
            |""".stripMargin)
      sql("INSERT INTO t (id) VALUES (1)")
      checkAnswer(
        sql("SELECT * FROM t"),
        Row(
          1,
          Map("NULL" -> null, "null" -> "v"),
          Row("NULL", null, 1),
          Seq(Row("a, (b", Seq("NULL", null)), null)))
    }
  }

  // every kind of SQL string literal, as elements of one array
  private val stringElements = Seq(
    "''",
    "' a '",
    "'a,b'",
    "'[a](b){c}'",
    "'say \"hi\"'",
    "\"it's\"",
    "'it\\'s \"x\"'",
    "'back\\\\slash'",
    "'end\\\\'",
    "'a\\nb'",
    "r'\\n'",
    "'left' 'right'",
    "'null'",
    "NULL"
  )

  test("Default Value: strings in complex types keep their SQL value") {
    val array = stringElements.mkString("ARRAY(", ", ", ")")
    val struct = stringElements.mkString("STRUCT(", ", ", ")")
    val map =
      stringElements.zipWithIndex.map { case (e, i) => s"$i, $e" }.mkString("MAP(", ", ", ")")
    val structType = stringElements.indices.map(i => s"f$i: STRING").mkString("STRUCT<", ", ", ">")
    withTable("t") {
      sql(s"""CREATE TABLE t (
             |  id INT,
             |  a ARRAY<STRING> DEFAULT $array,
             |  s $structType DEFAULT $struct,
             |  m MAP<INT, STRING> DEFAULT $map,
             |  n ARRAY<ARRAY<STRING>> DEFAULT ARRAY($array, NULL))
             |""".stripMargin)
      sql("INSERT INTO t (id) VALUES (1)")
      checkAnswer(
        sql("SELECT a, s, m, n FROM t"),
        sql(s"SELECT $array, $struct, $map, ARRAY($array, NULL)"))
    }
  }

  test("Default Value: complex defaults survive SHOW CREATE TABLE") {
    def roundTrip(elements: String): Unit = {
      withTable("t", "t2") {
        sql(
          s"CREATE TABLE t (id INT, a ARRAY<STRING> DEFAULT ARRAY($elements), " +
            "d ARRAY<DOUBLE> DEFAULT ARRAY(1.5D, NULL))")
        val ddl = sql("SHOW CREATE TABLE t").head().getString(0)
        val columns = ddl.substring(ddl.indexOf("a ARRAY<STRING>"), ddl.indexOf(")\nUSING"))
        sql(s"CREATE TABLE t2 (id INT, $columns)")
        Seq("t", "t2").foreach {
          t =>
            sql(s"INSERT INTO $t (id) VALUES (1)")
            checkAnswer(
              sql(s"SELECT a, d FROM $t"),
              sql(s"SELECT ARRAY($elements), ARRAY(1.5D, CAST(NULL AS DOUBLE))"))
        }
      }
    }

    roundTrip(stringElements.mkString(", "))
    withSparkSQLConf(
      "spark.sql.ansi.enabled" -> "true",
      "spark.sql.ansi.doubleQuotedIdentifiers" -> "true") {
      roundTrip("'a\\nb', 'it\\'s', 'say \"hi\"', NULL")
    }
    withSparkSQLConf("spark.sql.parser.escapedStringLiterals" -> "true") {
      roundTrip("'a\\nb', 'it\\'s', 'say \"hi\"', NULL")
    }
  }

  test("Default Value: complex defaults do not depend on the string literal mode") {
    withTable("t", "t2") {
      sql("""CREATE TABLE t (
            |  id INT,
            |  a ARRAY<STRING> DEFAULT ARRAY('end\\', 'it\'s "x"', NULL))
            |""".stripMargin)
      withSparkSQLConf("spark.sql.parser.escapedStringLiterals" -> "true") {
        sql("INSERT INTO t (id) VALUES (1)")
        sql("INSERT INTO t VALUES (2, DEFAULT)")
        sql("""MERGE INTO t USING (SELECT 3 AS id) s ON t.id = s.id
              |WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)
              |""".stripMargin)
        val ddl = sql("SHOW CREATE TABLE t").head().getString(0)
        val columns = ddl.substring(ddl.indexOf("a ARRAY<STRING>"), ddl.indexOf(")\nUSING"))
        sql(s"CREATE TABLE t2 (id INT, $columns)")
        sql("INSERT INTO t2 (id) VALUES (4)")
      }
      val expected = Seq("end\\", "it's \"x\"", null)
      checkAnswer(
        sql("SELECT * FROM t UNION ALL SELECT * FROM t2 ORDER BY id"),
        (1 to 4).map(Row(_, expected)))
    }
  }

  test("Default Value: complex defaults stored by earlier versions keep their meaning") {
    withTable("t", "t2") {
      sql("CREATE TABLE t (id INT, a ARRAY<STRING>)")
      // the SQL text as earlier versions stored it
      val legacy = "ARRAY('say \"hi\"', NULL)"
      paimonCatalog.alterTable(
        Identifier.create(dbName0, "t"),
        SchemaChange.updateColumnDefaultValue(Array("a"), legacy),
        false)
      sql("INSERT INTO t (id) VALUES (1)")
      checkAnswer(sql("SELECT a FROM t"), Row(Seq("'say hi'", "NULL")))

      val ddl = sql("SHOW CREATE TABLE t").head().getString(0)
      assert(ddl.contains(s"a ARRAY<STRING> DEFAULT $legacy"))
      // a new table reads the same text as SQL
      sql(s"CREATE TABLE t2 (id INT, a ARRAY<STRING> DEFAULT $legacy)")
      sql("INSERT INTO t2 (id) VALUES (1)")
      checkAnswer(sql("SELECT a FROM t2"), Row(Seq("say \"hi\"", null)))
    }
  }

  test("Default Value: complex default of a column added by schema evolution") {
    withTable("t", "t2") {
      sql("CREATE TABLE t (id INT, a ARRAY<STRING> DEFAULT ARRAY('tag', NULL))")
      sql("INSERT INTO t (id) VALUES (1)")
      sql("CREATE TABLE t2 (id INT)")
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        spark
          .table("t")
          .write
          .format("paimon")
          .mode("append")
          .save(loadTable("t2").location().toString)
      }
      sql("REFRESH TABLE t2")
      sql("INSERT INTO t2 VALUES (2, NULL)")
      checkAnswer(sql("SELECT a FROM t2 WHERE id = 2"), Row(Seq("tag", null)))
    }
  }

  test("Default Value: complex defaults that are not plain literals") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, a ARRAY<STRING>)")
      Seq("X'1F'", "TIMESTAMP '2024-01-01 00:00:00'", "DATE '2024-01-01'").foreach {
        literal =>
          val error = intercept[Throwable] {
            sql(s"ALTER TABLE t ALTER COLUMN a SET DEFAULT ARRAY($literal)")
          }
          assert(error.getMessage.contains("Unsupported default value"), error)
      }
      // an expression is stored as it was written
      sql("ALTER TABLE t ALTER COLUMN a SET DEFAULT ARRAY(upper('b'))")
      assert(loadTable("t").rowType().getField("a").defaultValue() == "ARRAY(upper('b'))")
    }
  }

  test("Default Value: update a row-tracking table") {
    withTable("t") {
      sql("""CREATE TABLE t (id INT, data INT, c INT DEFAULT 5)
            |TBLPROPERTIES ('row-tracking.enabled' = 'true')
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 1, 10), (2, 2, 20)")

      sql("UPDATE t SET data = 22 WHERE id = 2")
      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(1, 1, 10), Row(2, 22, 20)))
    }
  }

  test("Default Value: unsupported default value") {
    withTimeZone("Asia/Shanghai") {
      withTable("t") {
        assert(
          intercept[Throwable] {
            sql("""
                  |CREATE TABLE t (
                  |  a INT,
                  |  b TIMESTAMP DEFAULT current_timestamp(),
                  |  c TIMESTAMP_NTZ DEFAULT current_timestamp,
                  |  d DATE DEFAULT current_date()
                  |)
                  |""".stripMargin)
          }.getMessage
            .contains("Unsupported default value `current_timestamp()`"))

        sql("CREATE TABLE t (a INT DEFAULT 1)")
        assert(
          intercept[Throwable] {
            sql("""
                  |ALTER TABLE t ALTER COLUMN a SET DEFAULT current_timestamp()
                  |""".stripMargin)
          }.getMessage
            .contains("Unsupported default value `current_timestamp()`"))
      }
    }
  }
}
