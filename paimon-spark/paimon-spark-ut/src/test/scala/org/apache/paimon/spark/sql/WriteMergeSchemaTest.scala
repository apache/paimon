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

import org.apache.paimon.FileStore
import org.apache.paimon.catalog.{CachingCatalog, Identifier}
import org.apache.paimon.schema.{FileSystemSchemaManager, SchemaChange, TableSchema}
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.spark.catalyst.analysis.{MergeSchemaEvolutionHelper, PaimonAnalysis, PaimonMergeActionTags, PaimonMergeInto, PaimonRelation}
import org.apache.paimon.spark.commands.SchemaEvolutionHelper
import org.apache.paimon.table.{DelegatedFileStoreTable, FileStoreTable, FileStoreTableFactory}
import org.apache.paimon.types.DataTypes

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.plans.logical.MergeIntoTable
import org.apache.spark.sql.types.{ArrayType, IntegerType, LongType, StringType, StructField, StructType}

class WriteMergeSchemaTest extends PaimonSparkTestBase {

  import testImplicits._

  test("Write merge schema: dataframe write") {
    withTable("t") {
      sql("CREATE TABLE t (a INT, b STRING)")
      Seq((1, "1"), (2, "2"))
        .toDF("a", "b")
        .write
        .format("paimon")
        .mode("append")
        .saveAsTable("t")

      // new columns
      Seq((3, "3", 3))
        .toDF("a", "b", "c")
        .write
        .format("paimon")
        .mode("append")
        .option("write.merge-schema", "true")
        .saveAsTable("t")
      checkAnswer(
        sql("SELECT * FROM t ORDER BY a"),
        Seq(Row(1, "1", null), Row(2, "2", null), Row(3, "3", 3))
      )

      // missing columns and new columns
      Seq(("4", "4", 4))
        .toDF("d", "b", "c")
        .write
        .format("paimon")
        .mode("append")
        .option("write.merge-schema", "true")
        .saveAsTable("t")
      checkAnswer(
        sql("SELECT * FROM t ORDER BY a"),
        Seq(
          Row(null, "4", 4, "4"),
          Row(1, "1", null, null),
          Row(2, "2", null, null),
          Row(3, "3", 3, null))
      )
    }
  }

  test("Write merge schema: sql write") {
    withTable("t") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("CREATE TABLE t (a INT, b STRING)")
        sql("INSERT INTO t VALUES (1, '1'), (2, '2')")

        // new columns
        sql("INSERT INTO t BY NAME SELECT 3 AS a, '3' AS b, 3 AS c")
        checkAnswer(
          sql("SELECT * FROM t ORDER BY a"),
          Seq(Row(1, "1", null), Row(2, "2", null), Row(3, "3", 3))
        )

        // missing columns and new columns
        sql("INSERT INTO t BY NAME SELECT '4' AS d, '4' AS b, 4 AS c")
        checkAnswer(
          sql("SELECT * FROM t ORDER BY a"),
          Seq(
            Row(null, "4", 4, "4"),
            Row(1, "1", null, null),
            Row(2, "2", null, null),
            Row(3, "3", 3, null))
        )
      }
    }
  }

  test("Write merge schema: fail when merge schema is disabled but new columns are provided") {
    withTable("t") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "false") {
        sql("CREATE TABLE t (a INT, b STRING)")
        sql("INSERT INTO t VALUES (1, '1'), (2, '2')")

        val error = intercept[RuntimeException] {
          spark.sql("INSERT INTO t BY NAME SELECT 3 AS a, '3' AS b, 3 AS c")
        }.getMessage
        assert(error.contains("extra columns"))
      }
    }
  }

  test("Write merge schema: numeric types") {
    withTable("t") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("CREATE TABLE t (a INT, b STRING)")
        sql("INSERT INTO t VALUES (1, '1'), (2, '2')")

        // new columns with numeric types
        sql(
          "INSERT INTO t BY NAME SELECT 3 AS a, '3' AS b, " +
            "cast(10 as byte) AS byte_col, " +
            "cast(1000 as short) AS short_col, " +
            "100000 AS int_col, " +
            "10000000000L AS long_col, " +
            "cast(1.23 as float) AS float_col, " +
            "4.56 AS double_col, " +
            "cast(7.89 as decimal(10,2)) AS decimal_col")
        checkAnswer(
          sql("SELECT * FROM t ORDER BY a"),
          Seq(
            Row(1, "1", null, null, null, null, null, null, null),
            Row(2, "2", null, null, null, null, null, null, null),
            Row(
              3,
              "3",
              10.toByte,
              1000.toShort,
              100000,
              10000000000L,
              1.23f,
              4.56d,
              java.math.BigDecimal.valueOf(7.89))
          )
        )

        // missing columns and new columns with numeric types
        sql(
          "INSERT INTO t BY NAME SELECT '4' AS d, '4' AS b, " +
            "cast(20 as byte) AS byte_col, " +
            "cast(2000 as short) AS short_col, " +
            "200000 AS int_col, " +
            "20000000000L AS long_col, " +
            "cast(2.34 as float) AS float_col, " +
            "5.67 AS double_col, " +
            "cast(8.96 as decimal(10,2)) AS decimal_col")
        checkAnswer(
          sql("SELECT * FROM t ORDER BY a"),
          Seq(
            Row(
              null,
              "4",
              20.toByte,
              2000.toShort,
              200000,
              20000000000L,
              2.34f,
              5.67d,
              java.math.BigDecimal.valueOf(8.96),
              "4"),
            Row(1, "1", null, null, null, null, null, null, null, null),
            Row(2, "2", null, null, null, null, null, null, null, null),
            Row(
              3,
              "3",
              10.toByte,
              1000.toShort,
              100000,
              10000000000L,
              1.23f,
              4.56d,
              java.math.BigDecimal.valueOf(7.89),
              null)
          )
        )
      }
    }
  }

  test("Write merge schema: date and time types") {
    withTable("t") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("CREATE TABLE t (a INT, b STRING)")
        sql("INSERT INTO t VALUES (1, '1'), (2, '2')")

        // new columns with date and time types
        sql(
          "INSERT INTO t BY NAME SELECT 3 AS a, '3' AS b, " +
            "cast('2023-01-01' as date) AS date_col, " +
            "cast('2023-01-01 12:00:00' as timestamp) AS timestamp_col")
        checkAnswer(
          sql("SELECT * FROM t ORDER BY a"),
          Seq(
            Row(1, "1", null, null),
            Row(2, "2", null, null),
            Row(
              3,
              "3",
              java.sql.Date.valueOf("2023-01-01"),
              java.sql.Timestamp.valueOf("2023-01-01 12:00:00"))
          )
        )

        // missing columns and new columns with date and time types
        sql(
          "INSERT INTO t BY NAME SELECT '4' AS d, '4' AS b, " +
            "cast('2023-12-31' as date) AS date_col, " +
            "cast('2023-12-31 23:59:59' as timestamp) AS timestamp_col")
        checkAnswer(
          sql("SELECT * FROM t ORDER BY a"),
          Seq(
            Row(
              null,
              "4",
              java.sql.Date.valueOf("2023-12-31"),
              java.sql.Timestamp.valueOf("2023-12-31 23:59:59"),
              "4"),
            Row(1, "1", null, null, null),
            Row(2, "2", null, null, null),
            Row(
              3,
              "3",
              java.sql.Date.valueOf("2023-01-01"),
              java.sql.Timestamp.valueOf("2023-01-01 12:00:00"),
              null)
          )
        )
      }
    }
  }

  test("Write merge schema: complex types") {
    withTable("t") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("CREATE TABLE t (a INT, b STRING)")
        sql("INSERT INTO t VALUES (1, '1'), (2, '2')")

        // new columns with complex types
        sql(
          "INSERT INTO t BY NAME SELECT 3 AS a, '3' AS b, " +
            "array(1, 2, 3) AS array_col, " +
            "map('key1', 'value1', 'key2', 'value2') AS map_col, " +
            "struct('x', 1) AS struct_col")
        checkAnswer(
          sql("SELECT * FROM t ORDER BY a"),
          Seq(
            Row(1, "1", null, null, null),
            Row(2, "2", null, null, null),
            Row(3, "3", Array(1, 2, 3), Map("key1" -> "value1", "key2" -> "value2"), Row("x", 1))
          )
        )

        // missing columns and new columns with complex types
        sql(
          "INSERT INTO t BY NAME SELECT '4' AS d, '4' AS b, " +
            "array(4, 5, 6) AS array_col, " +
            "map('key3', 'value3') AS map_col, " +
            "struct('y', 2) AS struct_col")
        checkAnswer(
          sql("SELECT * FROM t ORDER BY a"),
          Seq(
            Row(null, "4", Array(4, 5, 6), Map("key3" -> "value3"), Row("y", 2), "4"),
            Row(1, "1", null, null, null, null),
            Row(2, "2", null, null, null, null),
            Row(
              3,
              "3",
              Array(1, 2, 3),
              Map("key1" -> "value1", "key2" -> "value2"),
              Row("x", 1),
              null)
          )
        )
      }
    }
  }

  test("Write merge schema: nested struct with new fields by sql") {
    withTable("t") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("CREATE TABLE t (id INT, info STRUCT<key1 STRUCT<key2 STRING, key3 STRING>>)")
        sql("INSERT INTO t VALUES (1, struct(struct('v2a', 'v3a')))")
        sql("INSERT INTO t VALUES (2, struct(struct('v2b', 'v3b')))")
        checkAnswer(
          sql("SELECT * FROM t ORDER BY id"),
          Seq(Row(1, Row(Row("v2a", "v3a"))), Row(2, Row(Row("v2b", "v3b"))))
        )

        // insert data with new nested field key4 added BEFORE key3 to verify byName semantics
        // inside struct (not positional). The named_struct ensures field names are explicit.
        sql("INSERT INTO t BY NAME " +
          "SELECT 3 AS id, " +
          "named_struct('key1', named_struct('key2', 'v2c', 'key4', 'v4c', 'key3', 'v3c')) AS info")
        checkAnswer(
          sql("SELECT * FROM t ORDER BY id"),
          Seq(
            Row(1, Row(Row("v2a", "v3a", null))),
            Row(2, Row(Row("v2b", "v3b", null))),
            Row(3, Row(Row("v2c", "v3c", "v4c"))))
        )
      }
    }
  }

  test("Write merge schema: binary and boolean types") {
    withTable("t") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("CREATE TABLE t (a INT, b STRING)")
        sql("INSERT INTO t VALUES (1, '1'), (2, '2')")

        // new columns with binary and boolean types
        sql(
          "INSERT INTO t BY NAME SELECT 3 AS a, '3' AS b, " +
            "cast('binary_data' as binary) AS binary_col, " +
            "true AS boolean_col")
        checkAnswer(
          sql("SELECT * FROM t ORDER BY a"),
          Seq(
            Row(1, "1", null, null),
            Row(2, "2", null, null),
            Row(3, "3", "binary_data".getBytes("UTF-8"), true)
          )
        )

        // missing columns and new columns with binary and boolean types
        sql(
          "INSERT INTO t BY NAME SELECT '4' AS d, '4' AS b, " +
            "cast('more_data' as binary) AS binary_col, " +
            "false AS boolean_col")
        checkAnswer(
          sql("SELECT * FROM t ORDER BY a"),
          Seq(
            Row(null, "4", "more_data".getBytes("UTF-8"), false, "4"),
            Row(1, "1", null, null, null),
            Row(2, "2", null, null, null),
            Row(3, "3", "binary_data".getBytes("UTF-8"), true, null)
          )
        )
      }
    }
  }

  test("Write merge schema: nested struct with new fields by dataframe") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, info STRUCT<key1 STRUCT<key2 STRING, key3 STRING>>)")
      sql("INSERT INTO t VALUES (1, struct(struct('v2a', 'v3a')))")

      // Construct a DataFrame with new nested field key4 in different order using explicit schema
      import org.apache.spark.sql.types._
      val dataSchema = StructType(
        Seq(
          StructField("id", IntegerType),
          StructField(
            "info",
            StructType(
              Seq(
                StructField(
                  "key1",
                  StructType(
                    Seq(
                      StructField("key2", StringType),
                      StructField("key4", StringType),
                      StructField("key3", StringType)
                    )))
              ))
          )
        ))
      val data = java.util.Arrays.asList(
        Row(2, Row(Row("v2b", "v4b", "v3b")))
      )
      spark
        .createDataFrame(data, dataSchema)
        .write
        .format("paimon")
        .mode("append")
        .option("write.merge-schema", "true")
        .saveAsTable("t")

      checkAnswer(
        sql("SELECT * FROM t ORDER BY id"),
        Seq(Row(1, Row(Row("v2a", "v3a", null))), Row(2, Row(Row("v2b", "v3b", "v4b"))))
      )
    }
  }

  test("Write merge schema: deeply nested struct with new fields") {
    withTable("t") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("CREATE TABLE t (id INT, data STRUCT<a STRUCT<b STRUCT<c1 STRING, c2 STRING>>>)")
        sql("INSERT INTO t VALUES (1, struct(struct(struct('c1v', 'c2v'))))")

        // Add new field c3 at the deepest level
        sql(
          "INSERT INTO t BY NAME " +
            "SELECT 2 AS id, " +
            "named_struct('a', named_struct('b', named_struct('c1', 'c1v2', 'c3', 'c3v2', 'c2', 'c2v2'))) AS data")
        checkAnswer(
          sql("SELECT * FROM t ORDER BY id"),
          Seq(
            Row(1, Row(Row(Row("c1v", "c2v", null)))),
            Row(2, Row(Row(Row("c1v2", "c2v2", "c3v2")))))
        )
      }
    }
  }

  test("Write merge schema: nested struct new fields and top-level new column together") {
    withTable("t") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("CREATE TABLE t (id INT, info STRUCT<f1 STRING, f2 STRING>)")
        sql("INSERT INTO t VALUES (1, struct('a', 'b'))")

        // Add both a new nested field f3 and a new top-level column extra
        sql(
          "INSERT INTO t BY NAME " +
            "SELECT 2 AS id, " +
            "named_struct('f1', 'c', 'f3', 'd', 'f2', 'e') AS info, " +
            "'top' AS extra")
        checkAnswer(
          sql("SELECT * FROM t ORDER BY id"),
          Seq(Row(1, Row("a", "b", null), null), Row(2, Row("c", "e", "d"), "top"))
        )
      }
    }
  }

  test("Write merge schema: nested struct with missing fields") {
    withTable("t") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("CREATE TABLE t (id INT, info STRUCT<f1 STRING, f2 STRING, f3 STRING>)")
        sql("INSERT INTO t VALUES (1, struct('a', 'b', 'c'))")

        // Data missing f1, no new fields — pure nested field missing
        sql(
          "INSERT INTO t BY NAME " +
            "SELECT 2 AS id, " +
            "named_struct('f2', 'y', 'f3', 'z') AS info")
        checkAnswer(
          sql("SELECT * FROM t ORDER BY id"),
          Seq(Row(1, Row("a", "b", "c")), Row(2, Row(null, "y", "z")))
        )

        // Data missing f2, and adding new field f4 in the middle
        sql(
          "INSERT INTO t BY NAME " +
            "SELECT 3 AS id, " +
            "named_struct('f1', 'x', 'f4', 'w', 'f3', 'z') AS info")

        // Data missing f1, f4 at the end (no new fields, just missing + reorder)
        sql(
          "INSERT INTO t BY NAME " +
            "SELECT 4 AS id, " +
            "named_struct('f2', 'p', 'f3', 'q', 'f4', 'r') AS info")
        checkAnswer(
          sql("SELECT * FROM t ORDER BY id"),
          Seq(
            Row(1, Row("a", "b", "c", null)),
            Row(2, Row(null, "y", "z", null)),
            Row(3, Row("x", null, "z", "w")),
            Row(4, Row(null, "p", "q", "r")))
        )
      }
    }
  }

  test("Write merge schema: nested struct with type evolution") {
    withTable("t") {
      withSparkSQLConf(
        "spark.paimon.write.merge-schema" -> "true",
        "spark.paimon.write.merge-schema.type-widening" -> "true") {
        sql("CREATE TABLE t (id INT, info STRUCT<f1 INT, f2 STRING>)")
        sql("INSERT INTO t VALUES (1, struct(10, 'a'))")

        // f1 evolves from INT to BIGINT, and add new field f3
        sql(
          "INSERT INTO t BY NAME " +
            "SELECT 2 AS id, " +
            "named_struct('f1', cast(20 as bigint), 'f3', 'new', 'f2', 'b') AS info")
        checkAnswer(
          sql("SELECT * FROM t ORDER BY id"),
          Seq(Row(1, Row(10L, "a", null)), Row(2, Row(20L, "b", "new")))
        )
      }
    }
  }

  test("Write merge schema: case-insensitive column matching with new column") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, name STRING)")
      sql("INSERT INTO t VALUES (1, 'a'), (2, 'b')")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("INSERT INTO t BY NAME SELECT 3 AS ID, 'c' AS NAME, 100 AS extra")
      }

      val columnNames = spark.table("t").schema.fieldNames
      assert(
        columnNames.length == 3,
        s"Expected 3 columns (id, name, extra) but got ${columnNames.length}: ${columnNames.mkString(", ")}")

      checkAnswer(
        sql("SELECT * FROM t ORDER BY id"),
        Seq(Row(1, "a", null), Row(2, "b", null), Row(3, "c", 100)))
    }
  }

  test("Write merge schema: case-insensitive dataframe write") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, name STRING)")
      Seq((1, "a"), (2, "b"))
        .toDF("id", "name")
        .write
        .format("paimon")
        .mode("append")
        .saveAsTable("t")

      Seq((3, "c", 100))
        .toDF("ID", "NAME", "extra")
        .write
        .format("paimon")
        .mode("append")
        .option("write.merge-schema", "true")
        .saveAsTable("t")

      val columnNames = spark.table("t").schema.fieldNames
      assert(
        columnNames.length == 3,
        s"Expected 3 columns but got ${columnNames.length}: ${columnNames.mkString(", ")}")

      checkAnswer(
        sql("SELECT * FROM t ORDER BY id"),
        Seq(Row(1, "a", null), Row(2, "b", null), Row(3, "c", 100)))
    }
  }

  test("Write merge schema: only case differs, no schema change") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, name STRING)")
      sql("INSERT INTO t VALUES (1, 'a')")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("INSERT INTO t BY NAME SELECT 2 AS ID, 'b' AS NAME")
      }

      val columnNames = spark.table("t").schema.fieldNames
      assert(
        columnNames.toSeq == Seq("id", "name"),
        s"Schema changed unexpectedly: ${columnNames.mkString(", ")}")

      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(1, "a"), Row(2, "b")))
    }
  }

  test("Write merge schema: repeated writes with alternating case") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, name STRING)")
      sql("INSERT INTO t VALUES (1, 'a')")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("INSERT INTO t BY NAME SELECT 2 AS ID, 'b' AS NAME")
        sql("INSERT INTO t BY NAME SELECT 3 AS Id, 'c' AS NaMe")
        sql("INSERT INTO t BY NAME SELECT 4 AS iD, 'd' AS nAmE")
      }

      val columnNames = spark.table("t").schema.fieldNames
      assert(columnNames.length == 2, s"Expected 2 columns but got: ${columnNames.mkString(", ")}")

      checkAnswer(
        sql("SELECT * FROM t ORDER BY id"),
        Seq(Row(1, "a"), Row(2, "b"), Row(3, "c"), Row(4, "d")))
    }
  }

  test("Write merge schema: nested struct case mismatch with new sub-field") {
    withTable("t") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("CREATE TABLE t (id INT, info STRUCT<key1: STRING, key2: STRING>)")
        sql("INSERT INTO t VALUES (1, named_struct('key1', 'a', 'key2', 'b'))")

        sql(
          "INSERT INTO t BY NAME SELECT 2 AS id, " +
            "named_struct('KEY1', 'A', 'KEY2', 'B', 'key3', 'C') AS info")

        val infoFields = spark
          .table("t")
          .schema("info")
          .dataType
          .asInstanceOf[org.apache.spark.sql.types.StructType]
          .fieldNames
        assert(
          infoFields.length == 3,
          s"Expected 3 sub-fields but got ${infoFields.length}: ${infoFields.mkString(", ")}")

        checkAnswer(
          sql("SELECT id, info.key1, info.key2, info.key3 FROM t ORDER BY id"),
          Seq(Row(1, "a", "b", null), Row(2, "A", "B", "C")))
      }
    }
  }

  test("Merge into with merge-schema: source uppercase should not create duplicate columns") {
    withTable("t") {
      sql("""CREATE TABLE t (id INT, name STRING, value INT)
            | USING paimon
            | TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1')""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'a', 10), (2, 'b', 20)")

      spark
        .sql("SELECT 1 AS ID, 'A' AS NAME, 100 AS VALUE UNION ALL SELECT 3 AS ID, 'c' AS NAME, 30 AS VALUE")
        .createOrReplaceTempView("s")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("""MERGE INTO t USING s ON t.id = s.ID
              | WHEN MATCHED THEN UPDATE SET *
              | WHEN NOT MATCHED THEN INSERT *""".stripMargin)
      }

      val columnNames = spark.table("t").schema.fieldNames.toSeq
      assert(
        columnNames.size == 3,
        s"Expected 3 columns but got ${columnNames.size}: ${columnNames.mkString(", ")}")

      checkAnswer(
        sql("SELECT id, name, value FROM t ORDER BY id"),
        Seq(Row(1, "A", 100), Row(2, "b", 20), Row(3, "c", 30)))
    }
  }

  test("Merge into with merge-schema: append-only target evolves schema") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, name STRING) USING paimon")
      sql("INSERT INTO t VALUES (1, 'a'), (2, 'b')")

      spark
        .sql("SELECT 1 AS id, 'a2' AS name, 100 AS value UNION ALL SELECT 3 AS id, 'c' AS name, 30 AS value")
        .createOrReplaceTempView("s")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("""MERGE INTO t USING s ON t.id = s.id
              | WHEN MATCHED THEN UPDATE SET *
              | WHEN NOT MATCHED THEN INSERT *""".stripMargin)
      }

      assert(spark.table("t").schema.fieldNames.toSeq == Seq("id", "name", "value"))
      checkAnswer(
        sql("SELECT id, name, value FROM t ORDER BY id"),
        Seq(Row(1, "a2", 100), Row(2, "b", null), Row(3, "c", 30)))
    }
  }

  test("Merge into with merge-schema: extra column with case-mismatched existing columns") {
    withTable("t") {
      sql("""CREATE TABLE t (id INT, name STRING)
            | USING paimon
            | TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1')""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'a'), (2, 'b')")

      spark
        .sql("SELECT 1 AS ID, 'A' AS NAME, 100 AS extra_col UNION ALL SELECT 3 AS ID, 'c' AS NAME, 30 AS extra_col")
        .createOrReplaceTempView("s")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("""MERGE INTO t USING s ON t.id = s.ID
              | WHEN MATCHED THEN UPDATE SET *
              | WHEN NOT MATCHED THEN INSERT *""".stripMargin)
      }

      val columnNames = spark.table("t").schema.fieldNames.toSeq
      assert(
        columnNames.size == 3,
        s"Expected 3 columns (id, name, extra_col) but got ${columnNames.size}: ${columnNames.mkString(", ")}")

      checkAnswer(
        sql("SELECT id, name, extra_col FROM t ORDER BY id"),
        Seq(Row(1, "A", 100), Row(2, "b", null), Row(3, "c", 30)))
    }
  }

  test("Merge into with merge-schema: only case differs, schema should not change") {
    withTable("t") {
      sql("""CREATE TABLE t (id INT, name STRING)
            | USING paimon
            | TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1')""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'a')")

      spark.sql("SELECT 1 AS ID, 'A' AS NAME").createOrReplaceTempView("s")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("""MERGE INTO t USING s ON t.id = s.ID
              | WHEN MATCHED THEN UPDATE SET *""".stripMargin)
      }

      val columnNames = spark.table("t").schema.fieldNames
      assert(
        columnNames.toSeq == Seq("id", "name"),
        s"Schema changed unexpectedly: ${columnNames.mkString(", ")}")

      checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, "A")))
    }
  }

  test("Merge into with merge-schema: nested struct fields case mismatch") {
    withTable("t") {
      sql("""CREATE TABLE t (id INT, info STRUCT<key1: STRING, key2: STRING>)
            | USING paimon
            | TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1')""".stripMargin)
      sql("INSERT INTO t VALUES (1, named_struct('key1', 'a', 'key2', 'b'))")

      spark
        .sql("SELECT 1 AS id, named_struct('KEY1', 'A', 'KEY2', 'B', 'key3', 'C') AS info")
        .createOrReplaceTempView("s")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("""MERGE INTO t USING s ON t.id = s.id
              | WHEN MATCHED THEN UPDATE SET *
              | WHEN NOT MATCHED THEN INSERT *""".stripMargin)
      }

      val infoFields = spark
        .table("t")
        .schema("info")
        .dataType
        .asInstanceOf[org.apache.spark.sql.types.StructType]
        .fieldNames
      assert(
        infoFields.length == 3,
        s"Expected 3 sub-fields but got ${infoFields.length}: ${infoFields.mkString(", ")}")

      checkAnswer(
        sql("SELECT id, info.key1, info.key2, info.key3 FROM t"),
        Seq(Row(1, "A", "B", "C")))
    }
  }

  test("Merge into with merge-schema: repeated writes with alternating case") {
    withTable("t") {
      sql("""CREATE TABLE t (id INT, name STRING)
            | USING paimon
            | TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1')""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'a')")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        spark.sql("SELECT 2 AS ID, 'b' AS NAME").createOrReplaceTempView("s1")
        sql("""MERGE INTO t USING s1 ON t.id = s1.ID
              | WHEN NOT MATCHED THEN INSERT *""".stripMargin)

        spark.sql("SELECT 3 AS Id, 'c' AS NaMe").createOrReplaceTempView("s2")
        sql("""MERGE INTO t USING s2 ON t.id = s2.Id
              | WHEN NOT MATCHED THEN INSERT *""".stripMargin)
      }

      val columnNames = spark.table("t").schema.fieldNames
      assert(columnNames.length == 2, s"Expected 2 columns but got: ${columnNames.mkString(", ")}")

      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(1, "a"), Row(2, "b"), Row(3, "c")))
    }
  }

  test("Merge into without merge-schema: case-insensitive matching works normally") {
    withTable("t") {
      sql("""CREATE TABLE t (id INT, name STRING)
            | USING paimon
            | TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1')""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'a'), (2, 'b')")

      spark
        .sql("SELECT 1 AS ID, 'A' AS NAME UNION ALL SELECT 3 AS ID, 'c' AS NAME")
        .createOrReplaceTempView("s")

      sql("""MERGE INTO t USING s ON t.id = s.ID
            | WHEN MATCHED THEN UPDATE SET *
            | WHEN NOT MATCHED THEN INSERT *""".stripMargin)

      val schema = spark.table("t").schema
      assert(
        schema.fieldNames.length == 2,
        s"Expected 2 columns but got: ${schema.fieldNames.mkString(", ")}")

      checkAnswer(
        sql("SELECT id, name FROM t ORDER BY id"),
        Seq(Row(1, "A"), Row(2, "b"), Row(3, "c")))
    }
  }

  test("Merge into without merge-schema: ARRAY<INT> target with ARRAY<BIGINT> source") {
    withTable("t") {
      sql("""CREATE TABLE t (id INT, ports ARRAY<INT>)
            | USING paimon
            | TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1')""".stripMargin)
      sql("INSERT INTO t VALUES (1, array(80, 443))")

      spark
        .sql("SELECT 1 AS id, array(cast(8080 as bigint), cast(9090 as bigint)) AS ports")
        .createOrReplaceTempView("s")

      sql("""MERGE INTO t USING s ON t.id = s.id
            | WHEN MATCHED THEN UPDATE SET *
            | WHEN NOT MATCHED THEN INSERT *""".stripMargin)

      val portsType = spark.table("t").schema("ports").dataType
      assert(
        portsType.simpleString == "array<int>",
        s"Expected array<int> but got ${portsType.simpleString}")

      checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, Seq(8080, 9090))))
    }
  }

  test("Write merge schema: INT to BIGINT keeps target type") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, value INT)")
      sql("INSERT INTO t VALUES (1, 100)")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("INSERT INTO t BY NAME SELECT 2 AS id, cast(200 as bigint) AS value")
      }

      val valueType = spark.table("t").schema("value").dataType
      assert(valueType.simpleString == "int", s"Expected int but got ${valueType.simpleString}")

      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(1, 100), Row(2, 200)))
    }
  }

  test("Merge into with merge-schema: case-sensitive mode treats different case as new columns") {
    withTable("t") {
      sql("""CREATE TABLE t (id INT, name STRING)
            | USING paimon
            | TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1')""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'a')")

      spark
        .sql("SELECT 1 AS ID, 'A' AS NAME, 100 AS extra")
        .createOrReplaceTempView("s")

      withSparkSQLConf(
        "spark.paimon.write.merge-schema" -> "true",
        "spark.sql.caseSensitive" -> "true") {
        sql("""MERGE INTO t USING s ON t.id = s.ID
              | WHEN MATCHED THEN UPDATE SET *
              | WHEN NOT MATCHED THEN INSERT *""".stripMargin)
      }

      val columnNames = spark.table("t").schema.fieldNames
      assert(
        columnNames.length == 5,
        s"Expected 5 columns (id, name, ID, NAME, extra) but got ${columnNames.length}: ${columnNames.mkString(", ")}")
    }
  }

  test("Write merge schema: array of struct missing nested field by dataframe") {
    withTable("t") {
      sql("""
            |CREATE TABLE t (
            |  ids ARRAY<BIGINT>,
            |  a BIGINT,
            |  b BIGINT,
            |  items ARRAY<STRUCT<
            |    f1: INT,
            |    f2: STRING,
            |    f3: STRING,
            |    f4: STRING,
            |    f5: STRING,
            |    f6: INT>>)
            |""".stripMargin)

      val sourceDataFrame = sql("""
                                  |SELECT
                                  |  array(1, 2) AS ids,
                                  |  1 AS a,
                                  |  2 AS b,
                                  |  array(named_struct(
                                  |    'f1', 10,
                                  |    'f2', 'v2',
                                  |    'f3', 'v3',
                                  |    'f4', 'v4',
                                  |    'f5', 'v5')) AS items
                                  |""".stripMargin)

      val alignedDataFrame = sourceDataFrame.select(
        sourceDataFrame("ids").cast("ARRAY<BIGINT>").as("ids"),
        sourceDataFrame("a").cast("BIGINT").as("a"),
        sourceDataFrame("b").cast("BIGINT").as("b"),
        sourceDataFrame("items")
      )

      alignedDataFrame.write
        .format("paimon")
        .mode("append")
        .option("write.merge-schema", "true")
        .saveAsTable("t")

      checkAnswer(
        sql("SELECT * FROM t"),
        Seq(Row(Seq(1L, 2L), 1L, 2L, Seq(Row(10, "v2", "v3", "v4", "v5", null)))))
    }
  }

  test("Merge into with merge-schema: ARRAY<INT> to ARRAY<BIGINT> keeps target type") {
    withTable("t") {
      sql("""CREATE TABLE t (id INT, ports ARRAY<INT>)
            | USING paimon
            | TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1')""".stripMargin)
      sql("INSERT INTO t VALUES (1, array(80, 443))")

      spark
        .sql("SELECT 1 AS id, array(cast(8080 as bigint), cast(9090 as bigint)) AS ports")
        .createOrReplaceTempView("s")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("""MERGE INTO t USING s ON t.id = s.id
              | WHEN MATCHED THEN UPDATE SET *
              | WHEN NOT MATCHED THEN INSERT *""".stripMargin)
      }

      val portsType = spark.table("t").schema("ports").dataType
      assert(
        portsType.simpleString == "array<int>",
        s"Expected array<int> but got ${portsType.simpleString}")

      checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, Seq(8080, 9090))))
    }
  }

  test("Write merge schema: case-sensitive mode treats different case as new columns") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, name STRING)")
      sql("INSERT INTO t VALUES (1, 'a')")

      withSparkSQLConf(
        "spark.paimon.write.merge-schema" -> "true",
        "spark.sql.caseSensitive" -> "true") {
        sql("INSERT INTO t BY NAME SELECT 2 AS ID, 'b' AS NAME, 100 AS extra")
      }

      val columnNames = spark.table("t").schema.fieldNames
      assert(
        columnNames.length == 5,
        s"Expected 5 columns (id, name, ID, NAME, extra) but got ${columnNames.length}: ${columnNames.mkString(", ")}")
    }
  }

  test("Merge into with type-widening=true: INT to BIGINT widens existing column") {
    withTable("t") {
      sql("""CREATE TABLE t (id INT, v INT)
            | USING paimon
            | TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1')""".stripMargin)
      sql("INSERT INTO t VALUES (1, 10)")

      spark.sql("SELECT 1 AS id, cast(200 AS bigint) AS v").createOrReplaceTempView("s")

      withSparkSQLConf(
        "spark.paimon.write.merge-schema" -> "true",
        "spark.paimon.write.merge-schema.type-widening" -> "true") {
        sql("""MERGE INTO t USING s ON t.id = s.id
              | WHEN MATCHED THEN UPDATE SET *""".stripMargin)
      }

      assert(spark.table("t").schema("v").dataType.simpleString == "bigint")
      checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, 200L)))
    }
  }

  test("Merge into with type-widening=true: ARRAY element widening throws (known limitation)") {
    withTable("t") {
      sql("""CREATE TABLE t (id INT, ports ARRAY<INT>)
            | USING paimon
            | TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1')""".stripMargin)
      sql("INSERT INTO t VALUES (1, array(80))")

      spark
        .sql("SELECT 2 AS id, array(cast(9090 AS bigint)) AS ports")
        .createOrReplaceTempView("s")

      // KNOWN LIMITATION: widening the element type of ARRAY/MAP is not yet supported by
      // SchemaManager.generateTableSchema (CastExecutors has no ARRAY<INT> -> ARRAY<BIGINT>
      // rule). Tracked as a follow-up; until then type-widening on complex element types throws.
      withSparkSQLConf(
        "spark.paimon.write.merge-schema" -> "true",
        "spark.paimon.write.merge-schema.type-widening" -> "true") {
        intercept[Exception] {
          sql("""MERGE INTO t USING s ON t.id = s.id
                | WHEN MATCHED THEN UPDATE SET *
                | WHEN NOT MATCHED THEN INSERT *""".stripMargin)
        }
      }
    }
  }

  private def writeWithSchemaEvolution(mode: String, projection: String): Unit =
    withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
      if (mode == "MERGE") {
        sql(s"""MERGE INTO t USING (SELECT $projection) s ON false
               |WHEN NOT MATCHED THEN INSERT *""".stripMargin)
      } else {
        sql(s"INSERT INTO t BY NAME SELECT $projection")
      }
    }

  Seq("MERGE", "INSERT").foreach {
    mode =>
      test(s"$mode: NULL and empty collections preserve existing types") {
        withTable("t") {
          sql("""CREATE TABLE t (
                | id INT, label STRING, items ARRAY<STRING>, attrs MAP<STRING, INT>,
                | payload STRUCT<name: STRING>) USING paimon""".stripMargin)
          val before = spark.table("t").schema
          withSparkSQLConf("spark.paimon.write.merge-schema.type-widening" -> "true") {
            writeWithSchemaEvolution(
              mode,
              "1 AS id, NULL AS label, array() AS items, map() AS attrs, NULL AS payload")
          }
          assert(spark.table("t").schema == before)
          checkAnswer(sql("SELECT * FROM t"), Row(1, null, Seq.empty, Map.empty, null))
        }
      }

      test(s"$mode: nested NULL preserves typed additions in structs, arrays and maps") {
        withTable("t") {
          sql("""CREATE TABLE t (
                | id INT, payload STRUCT<name: STRING>,
                | items ARRAY<STRUCT<name: STRING>>,
                | attrs MAP<STRING, STRUCT<name: STRING>>) USING paimon""".stripMargin)
          sql("""INSERT INTO t VALUES (
                | 0, named_struct('name', 'old'), array(named_struct('name', 'old')),
                | map('key', named_struct('name', 'old')))""".stripMargin)

          writeWithSchemaEvolution(
            mode,
            """1 AS id, named_struct('name', NULL, 'added', 10) AS payload,
              |array(named_struct('name', NULL, 'added', 20)) AS items,
              |map('key', named_struct('name', NULL, 'added', 30)) AS attrs""".stripMargin
          )

          checkAnswer(
            sql("SELECT * FROM t ORDER BY id"),
            Seq(
              Row(0, Row("old", null), Seq(Row("old", null)), Map("key" -> Row("old", null))),
              Row(1, Row(null, 10), Seq(Row(null, 20)), Map("key" -> Row(null, 30))))
          )
          assert(
            spark.table("t").schema("payload").dataType.asInstanceOf[StructType].fieldNames.toSeq ==
              Seq("name", "added"))
        }
      }

      test(s"$mode: nested NULL does not suppress sibling type widening") {
        withTable("t") {
          sql("CREATE TABLE t (id INT, payload STRUCT<value: INT, label: STRING>) USING paimon")
          sql("INSERT INTO t VALUES (0, named_struct('value', 10, 'label', 'old'))")
          withSparkSQLConf("spark.paimon.write.merge-schema.type-widening" -> "true") {
            writeWithSchemaEvolution(
              mode,
              "1 AS id, named_struct('value', 2147483648L, 'label', NULL) AS payload")
          }
          val payload = spark.table("t").schema("payload").dataType.asInstanceOf[StructType]
          assert(payload("value").dataType == LongType)
          assert(payload("label").dataType == StringType)
          checkAnswer(
            sql("SELECT * FROM t ORDER BY id"),
            Seq(Row(0, Row(10L, "old")), Row(1, Row(2147483648L, null))))
        }
      }

      test(s"$mode: explicit casts allow new NULL and empty-array columns") {
        withTable("t") {
          sql("CREATE TABLE t (id INT) USING paimon")
          writeWithSchemaEvolution(
            mode,
            "1 AS id, CAST(NULL AS STRING) AS label, CAST(array() AS ARRAY<STRING>) AS items")
          assert(spark.table("t").schema("label").dataType == StringType)
          assert(spark.table("t").schema("items").dataType == ArrayType(StringType))
          checkAnswer(sql("SELECT * FROM t"), Row(1, null, Seq.empty))
        }
      }

      Seq(
        ("NULL AS extra", "`extra`"),
        ("array() AS extra", "`extra`.`element`"),
        ("map() AS extra", "`extra`.`key`"),
        ("named_struct('name', NULL, 'extra', NULL) AS payload", "`payload`.`extra`"),
        ("array(named_struct('name', NULL, 'extra', NULL)) AS items", "`items`.`element`.`extra`"),
        (
          "map('key', named_struct('name', NULL, 'extra', NULL)) AS attrs",
          "`attrs`.`value`.`extra`")
      ).foreach {
        case (projection, path) =>
          test(s"$mode: reject an untyped new field at $path without changing the table") {
            withTable("t") {
              sql("""CREATE TABLE t (
                    | id INT, payload STRUCT<name: STRING>,
                    | items ARRAY<STRUCT<name: STRING>>,
                    | attrs MAP<STRING, STRUCT<name: STRING>>) USING paimon""".stripMargin)
              val before = spark.table("t").schema
              val error = intercept[Exception] {
                writeWithSchemaEvolution(mode, s"1 AS id, $projection")
              }
              assert(error.getMessage.contains(s"Cannot infer the type of field $path"))
              assert(error.getMessage.contains("CAST"))
              assert(spark.table("t").schema == before)
              checkAnswer(sql("SELECT COUNT(*) FROM t"), Row(0L))
            }
          }
      }
  }

  Seq(false, true).foreach {
    caseSensitive =>
      test(s"NULL resolution respects nested field case sensitivity: $caseSensitive") {
        withTable("t") {
          sql("CREATE TABLE t (id INT, payload STRUCT<Name: STRING>) USING paimon")
          withSparkSQLConf("spark.sql.caseSensitive" -> caseSensitive.toString) {
            if (caseSensitive) {
              val error = intercept[Exception] {
                writeWithSchemaEvolution("MERGE", "1 AS id, named_struct('name', NULL) AS payload")
              }
              assert(error.getMessage.contains("`payload`.`name`"))
              writeWithSchemaEvolution("MERGE", "1 AS id, named_struct('Name', NULL) AS payload")
            } else {
              writeWithSchemaEvolution("MERGE", "1 AS ID, named_struct('name', NULL) AS PAYLOAD")
            }
          }
          checkAnswer(sql("SELECT * FROM t"), Row(1, Row(null)))
          assert(
            spark.table("t").schema("payload").dataType.asInstanceOf[StructType].fieldNames.toSeq ==
              Seq("Name"))
        }
      }
  }

  test("MERGE UPDATE resolves nested NULL while adding a typed field") {
    withTable("t") {
      sql("""CREATE TABLE t (id INT, payload STRUCT<name: STRING>) USING paimon
            |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1')""".stripMargin)
      sql("INSERT INTO t VALUES (1, named_struct('name', 'old'))")
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("""MERGE INTO t
              |USING (SELECT 1 AS id, named_struct('name', NULL, 'added', 10) AS payload) s
              |ON t.id = s.id
              |WHEN MATCHED THEN UPDATE SET *""".stripMargin)
      }
      checkAnswer(sql("SELECT * FROM t"), Row(1, Row(null, 10)))
    }
  }

  for (withPk <- Seq(false, true); useV2Write <- Seq(true, false)) {
    test(
      s"MERGE INTO with merge-schema after earlier write evolved schema: withPk=$withPk, useV2Write=$useV2Write") {
      withSparkSQLConf("spark.paimon.write.use-v2-write" -> useV2Write.toString) {
        withTable("t", "merge_src") {
          val tblProps =
            if (withPk) "TBLPROPERTIES ('primary-key' = 'a', 'bucket' = '1')" else ""
          sql(s"CREATE TABLE t (a INT, b INT) $tblProps")
          sql("INSERT INTO t VALUES (1, 1), (2, 2)")
          checkAnswer(sql("SELECT * FROM t ORDER BY a"), Seq(Row(1, 1), Row(2, 2)))

          Seq((4, 4, 4), (5, 5, 5))
            .toDF("a", "b", "d")
            .writeTo("t")
            .option("write.merge-schema", "true")
            .append()

          sql("CREATE TABLE merge_src (a INT, b INT, c INT)")
          sql("INSERT INTO merge_src VALUES (1, 10, 100), (3, 30, 300), (4, 40, 400)")

          withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
            sql("""MERGE INTO t AS target
                  |USING merge_src AS source
                  |ON target.a = source.a
                  |WHEN MATCHED THEN UPDATE SET *
                  |WHEN NOT MATCHED THEN INSERT *""".stripMargin)

            // Also verify unaliased MERGE INTO after further schema evolution
            sql("""MERGE INTO t
                  |USING (SELECT 2 AS a, 20 AS b, 2000 AS e) s
                  |ON t.a = s.a
                  |WHEN MATCHED THEN UPDATE SET *
                  |WHEN NOT MATCHED THEN INSERT *""".stripMargin)
          }

          checkAnswer(
            sql("SELECT * FROM t ORDER BY a"),
            Seq(
              Row(1, 10, null, 100, null),
              Row(2, 20, null, null, 2000),
              Row(3, 30, null, 300, null),
              Row(4, 40, 4, 400, null),
              Row(5, 5, 5, null, null))
          )
          checkAnswer(sql("SELECT MAX(schema_id) FROM `t$files`"), Seq(Row(3L)))
        }
      }
    }
  }

  test("MERGE INTO with merge-schema after SQL type widening and path-based schema evolution") {
    withTable("t", "merge_src") {
      sql("CREATE TABLE t (a INT, b VARCHAR(5))")
      sql("INSERT INTO t VALUES (1, 'aa'), (2, 'bb')")
      checkAnswer(sql("SELECT * FROM t ORDER BY a"), Seq(Row(1, "aa"), Row(2, "bb")))

      withSparkSQLConf(
        "spark.paimon.write.merge-schema" -> "true",
        "spark.paimon.write.merge-schema.type-widening" -> "true") {
        sql("INSERT INTO t BY NAME SELECT 4 AS a, 'longer_than_five' AS b")
      }

      val location = loadTable("t").location().toString
      Seq((5, "ee", 50))
        .toDF("a", "b", "d")
        .write
        .format("paimon")
        .mode("append")
        .option("write.merge-schema", "true")
        .save(location)

      sql("CREATE TABLE merge_src (a INT, b STRING, c INT)")
      sql("INSERT INTO merge_src VALUES (1, 'updated_1', 100), (3, 'inserted_3', 300)")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("""MERGE INTO t
              |USING merge_src s
              |ON t.a = s.a
              |WHEN MATCHED THEN UPDATE SET *
              |WHEN NOT MATCHED THEN INSERT *""".stripMargin)
      }

      assert(spark.table("t").schema("b").dataType == StringType)
      checkAnswer(
        sql("SELECT * FROM t ORDER BY a"),
        Seq(
          Row(1, "updated_1", null, 100),
          Row(2, "bb", null, null),
          Row(3, "inserted_3", null, 300),
          Row(4, "longer_than_five", null, null),
          Row(5, "ee", 50, null))
      )
      checkAnswer(sql("SELECT MAX(schema_id) FROM `t$files`"), Seq(Row(3L)))
    }
  }

  test("MERGE INTO with merge-schema refreshes stale cached target after external schema change") {
    withTable("t", "merge_src") {
      sql("CREATE TABLE t (a INT, b INT)")
      sql("INSERT INTO t VALUES (1, 1), (2, 2)")
      checkAnswer(sql("SELECT * FROM t ORDER BY a"), Seq(Row(1, 1), Row(2, 2)))

      val cachingCatalog = paimonCatalog.asInstanceOf[CachingCatalog]
      val identifier = Identifier.create(dbName0, "t")
      assert(cachingCatalog.tableCache().asMap().containsKey(identifier))

      cachingCatalog
        .wrapped()
        .alterTable(
          identifier,
          java.util.Arrays.asList(
            SchemaChange.updateColumnType("a", DataTypes.BIGINT()),
            SchemaChange.addColumn("d", DataTypes.INT())),
          false)
      assert(cachingCatalog.tableCache().asMap().containsKey(identifier))

      sql("CREATE TABLE merge_src (a INT, b INT, c INT)")
      sql("INSERT INTO merge_src VALUES (1, 10, 100), (3, 30, 300)")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("""MERGE INTO t
              |USING merge_src s
              |ON t.a = s.a
              |WHEN MATCHED THEN UPDATE SET *
              |WHEN NOT MATCHED THEN INSERT *""".stripMargin)
      }

      checkAnswer(
        sql("SELECT * FROM t ORDER BY a"),
        Seq(Row(1L, 10, null, 100), Row(2L, 2, null, null), Row(3L, 30, null, 300))
      )
      checkAnswer(sql("SELECT MAX(schema_id) FROM `t$files`"), Seq(Row(2L)))
    }
  }

  test(
    "MERGE INTO with merge-schema refreshes stale CHAR target, reordered/dropped columns, and branch") {
    withTable("t", "t_branch", "merge_src") {
      sql(
        "CREATE TABLE t (a INT, b CHAR(4), dropped INT) TBLPROPERTIES ('primary-key' = 'a', 'bucket' = '1')")
      sql("INSERT INTO t VALUES (1, 'abcd', 9), (2, 'efgh', 8)")
      checkAnswer(sql("SELECT * FROM t ORDER BY a"), Seq(Row(1, "abcd", 9), Row(2, "efgh", 8)))

      val cachingCatalog = paimonCatalog.asInstanceOf[CachingCatalog]
      val identifier = Identifier.create(dbName0, "t")
      cachingCatalog
        .wrapped()
        .alterTable(
          identifier,
          java.util.Arrays.asList(
            SchemaChange.dropColumn("dropped"),
            SchemaChange.updateColumnType("b", DataTypes.STRING()),
            SchemaChange
              .addColumn("first_col", DataTypes.INT(), null, SchemaChange.Move.first("first_col"))
          ),
          false
        )

      sql("CREATE TABLE merge_src (a INT, b STRING, c INT)")
      sql("INSERT INTO merge_src VALUES (1, 'longer_xy', 100), (3, 'longer_zz', 300)")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("""MERGE INTO t AS target
              |USING merge_src s
              |ON target.a = s.a AND target.b = 'abcd'
              |WHEN MATCHED THEN UPDATE SET *
              |WHEN NOT MATCHED THEN INSERT *""".stripMargin)
      }

      checkAnswer(
        sql("SELECT * FROM t ORDER BY a"),
        Seq(
          Row(null, 1, "longer_xy", 100),
          Row(null, 2, "efgh", null),
          Row(null, 3, "longer_zz", 300))
      )

      sql("CREATE TABLE t_branch (a INT, b INT)")
      sql("INSERT INTO t_branch VALUES (1, 1)")
      sql(s"CALL paimon.sys.create_branch('$dbName0.t_branch', 'dev')")
      sql("INSERT INTO `t_branch$branch_dev` VALUES (2, 2), (3, 3)")
      checkAnswer(sql("SELECT * FROM `t_branch$branch_dev` ORDER BY a"), Seq(Row(2, 2), Row(3, 3)))

      val branchIdentifier = new Identifier(dbName0, "t_branch", "dev")
      assert(cachingCatalog.tableCache().asMap().containsKey(branchIdentifier))
      cachingCatalog
        .wrapped()
        .alterTable(
          branchIdentifier,
          java.util.Collections.singletonList(SchemaChange.addColumn("d", DataTypes.INT())),
          false)

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("""MERGE INTO `t_branch$branch_dev` AS target
              |USING (SELECT 2 AS a, 20 AS b, 200 AS c) s
              |ON target.a = s.a
              |WHEN MATCHED THEN UPDATE SET *""".stripMargin)
      }

      checkAnswer(
        sql("SELECT * FROM `t_branch$branch_dev` ORDER BY a"),
        Seq(Row(2, 20, null, 200), Row(3, 3, null, null)))
      checkAnswer(sql("SELECT * FROM t_branch ORDER BY a"), Seq(Row(1, 1)))
    }
  }

  test("MERGE INTO commitEvolvedSchemaAtExecution rejects concurrent conflict without orphan") {
    withTable("t") {
      sql("CREATE TABLE t (a INT, b INT)")
      sql("INSERT INTO t VALUES (1, 1)")
      checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, 1)))

      val cachingCatalog = paimonCatalog.asInstanceOf[CachingCatalog]
      val identifier = Identifier.create(dbName0, "t")
      val baseTable = loadTable("t")
      val relation = PaimonRelation.getPaimonRelation(spark.table("t").queryExecution.analyzed)
      val evolvedTable = SchemaEvolutionHelper
        .evolvedTableInMemory(
          baseTable,
          StructType(Seq(StructField("c", IntegerType, nullable = true))),
          spark)
        .get

      // Case 1: Another writer concurrently committed a different schema-1 (`other` instead of `c`).
      cachingCatalog
        .wrapped()
        .alterTable(
          identifier,
          java.util.Collections.singletonList(SchemaChange.addColumn("other", DataTypes.STRING())),
          false)
      assert(cachingCatalog.tableCache().asMap().containsKey(identifier))

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        val ex = intercept[IllegalStateException] {
          SchemaEvolutionHelper.commitEvolvedSchemaAtExecution(evolvedTable, relation, spark)
        }
        assert(ex.getMessage.contains("changed concurrently"))
      }
      assert(baseTable.schemaManager().latest().get().id() == 1L)
      assert(!cachingCatalog.tableCache().asMap().containsKey(identifier))

      // Case 2: Another writer committed schema-2 (`latest.id() > targetSchema.id()`), ensure no
      // orphaned schema-3 is persisted before rejecting.
      cachingCatalog
        .wrapped()
        .alterTable(
          identifier,
          java.util.Collections.singletonList(SchemaChange.addColumn("other2", DataTypes.INT())),
          false)
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        val ex = intercept[IllegalStateException] {
          SchemaEvolutionHelper.commitEvolvedSchemaAtExecution(evolvedTable, relation, spark)
        }
        assert(ex.getMessage.contains("changed concurrently"))
      }
      assert(baseTable.schemaManager().latest().get().id() == 2L)
    }
  }

  test("MERGE INTO with merge-schema: single writer adding new STRUCT and nested columns") {
    withTable("t") {
      sql(
        "CREATE TABLE t (id INT) USING paimon TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1')")
      sql("INSERT INTO t VALUES (1)")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("""MERGE INTO t
              |USING (
              |  SELECT 1 AS id,
              |         named_struct('x', 42, 'nested', named_struct('y', 'ok')) AS payload,
              |         array(named_struct('k', 7)) AS items
              |  UNION ALL
              |  SELECT 2 AS id,
              |         named_struct('x', 99, 'nested', named_struct('y', 'new')) AS payload,
              |         array(named_struct('k', 8)) AS items
              |) s
              |ON t.id = s.id
              |WHEN MATCHED THEN UPDATE SET *
              |WHEN NOT MATCHED THEN INSERT *""".stripMargin)
      }

      checkAnswer(
        sql("SELECT id, payload.x, payload.nested.y, items[0].k FROM t ORDER BY id"),
        Seq(Row(1, 42, "ok", 7), Row(2, 99, "new", 8)))
    }
  }

  test(
    "MERGE INTO commitEvolvedSchemaAtExecution rejects competing commit injected after initial latest() read") {
    withTable("t_cat", "t_fs") {
      // Case 1: Catalog-backed table — competing alterTable injected right between initial
      // schemaManager.latest() check and table.store().mergeSchema(...).
      sql("CREATE TABLE t_cat (a INT, b INT)")
      sql("INSERT INTO t_cat VALUES (1, 1)")

      val cachingCatalog = paimonCatalog.asInstanceOf[CachingCatalog]
      val identifier = Identifier.create(dbName0, "t_cat")
      val baseCatTable = loadTable("t_cat")
      val catRelation =
        PaimonRelation.getPaimonRelation(spark.table("t_cat").queryExecution.analyzed)
      val evolvedCatTable = SchemaEvolutionHelper
        .evolvedTableInMemory(
          baseCatTable,
          StructType(Seq(StructField("c", IntegerType, nullable = true))),
          spark)
        .get
      val evolvedCatRelation = PaimonMergeActionTags.markPendingSchemaEvolution(catRelation, 0L)

      var injectedCatalogConflict = false
      val racingCatTable = new StoreHookTable(
        evolvedCatTable,
        () => {
          injectedCatalogConflict = true
          cachingCatalog
            .wrapped()
            .alterTable(
              identifier,
              java.util.Collections.singletonList(
                SchemaChange.addColumn("other", DataTypes.STRING())),
              false)
        }
      )

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        val ex = intercept[IllegalStateException] {
          SchemaEvolutionHelper.commitEvolvedSchemaAtExecution(
            racingCatTable,
            evolvedCatRelation,
            spark)
        }
        assert(ex.getMessage.contains("changed concurrently"))
      }
      assert(injectedCatalogConflict)
      val latestCatSchema = baseCatTable.schemaManager().latest().get()
      assert(latestCatSchema.id() == 1L)
      assert(
        scala.collection.JavaConverters.asScalaBuffer(latestCatSchema.fieldNames()).toSeq ==
          Seq("a", "b", "other"))
      assert(!cachingCatalog.tableCache().asMap().containsKey(identifier))

      // Case 2: Filesystem-only table (no CatalogLoader) — competing FileSystemSchemaManager
      // commit injected right between initial latest() check and store().mergeSchema(...).
      sql("CREATE TABLE t_fs (a INT, b INT)")
      sql("INSERT INTO t_fs VALUES (1, 1)")

      val fsLocation = loadTable("t_fs").location()
      val baseFsTable = FileStoreTableFactory.create(loadTable("t_fs").fileIO(), fsLocation)
      val fsRelation =
        PaimonRelation.getPaimonRelation(spark.table("t_fs").queryExecution.analyzed)
      val evolvedFsTable = SchemaEvolutionHelper
        .evolvedTableInMemory(
          baseFsTable,
          StructType(Seq(StructField("c", IntegerType, nullable = true))),
          spark)
        .get
      val evolvedFsRelation = PaimonMergeActionTags.markPendingSchemaEvolution(fsRelation, 0L)

      var injectedFsConflict = false
      val racingFsTable = new StoreHookTable(
        evolvedFsTable,
        () => {
          injectedFsConflict = true
          val fsSchemaManager = new FileSystemSchemaManager(baseFsTable.fileIO(), fsLocation)
          fsSchemaManager.commitChanges(SchemaChange.addColumn("other", DataTypes.STRING()))
        }
      )

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        val ex = intercept[IllegalStateException] {
          SchemaEvolutionHelper.commitEvolvedSchemaAtExecution(
            racingFsTable,
            evolvedFsRelation,
            spark)
        }
        assert(ex.getMessage.contains("changed concurrently"))
      }
      assert(injectedFsConflict)
      val latestFsSchema = baseFsTable.schemaManager().latest().get()
      assert(latestFsSchema.id() == 1L)
      assert(
        scala.collection.JavaConverters.asScalaBuffer(latestFsSchema.fieldNames()).toSeq ==
          Seq("a", "b", "other"))
    }
  }

  test(
    "PaimonAnalysis preserves uncommitted in-memory MergeIntoTable schema evolution across passes") {
    withTable("t") {
      sql("""CREATE TABLE t (id INT, payload STRUCT<name: STRING>) USING paimon
            |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1')""".stripMargin)
      sql("INSERT INTO t VALUES (1, named_struct('name', 'old'))")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        val targetPlan = spark.table("t").queryExecution.analyzed
        val sourcePlan = spark
          .sql("SELECT 1 AS id, named_struct('name', NULL, 'added', 10) AS payload, 'x' AS extra")
          .as("s")
          .queryExecution
          .analyzed
        val rawMerge = spark.sessionState.sqlParser
          .parsePlan("""MERGE INTO t
                       |USING s
                       |ON t.id = s.id
                       |WHEN MATCHED THEN UPDATE SET *""".stripMargin)
          .asInstanceOf[MergeIntoTable]
          .copy(targetTable = targetPlan, sourceTable = sourcePlan)

        // Simulate Spark 4.1's multi-pass Resolution batch:
        // 1) PaimonAnalysis resolves the initial MergeIntoTable.
        // 2) Spark41MergeIntoRewrite evolves the target schema in memory and aligns actions,
        //    returning MergeIntoTable without ALIGNED because v2Table.copy drops row-level ops.
        // 3) PaimonAnalysis runs again on the next Resolution iteration while on-disk schema is 0.
        // 4) Post-hoc PaimonMergeInto converts the evolved plan and executes it cleanly.
        val resolvedMerge = new PaimonAnalysis(spark).apply(rawMerge).asInstanceOf[MergeIntoTable]
        val helper = new MergeSchemaEvolutionHelper {
          def evolveAndAlign(m: MergeIntoTable): MergeIntoTable = {
            val rel = PaimonRelation.getPaimonRelation(m.targetTable)
            val tbl = rel.table.asInstanceOf[org.apache.paimon.spark.SparkTable]
            val evolved = evolveTargetIfNeeded(m, rel, tbl, spark, _.notMatchedBySourceActions)
              .map(_._1)
              .getOrElse(m)
            alignAllMergeActions(evolved, evolved.targetTable.output)
          }
        }
        val mergeAfterFirst = helper.evolveAndAlign(resolvedMerge)
        val targetAfterFirst = PaimonRelation.getPaimonRelation(mergeAfterFirst.targetTable)
        val tableAfterFirst =
          targetAfterFirst.table
            .asInstanceOf[org.apache.paimon.spark.SparkTable]
            .getTable
            .asInstanceOf[org.apache.paimon.table.FileStoreTable]
        assert(tableAfterFirst.schema().id() == 1L)
        assert(loadTable("t").schemaManager().latest().get().id() == 0L)
        assert(PaimonMergeActionTags.pendingSchemaEvolutionBaseId(targetAfterFirst).contains(0L))
        assert(SchemaEvolutionHelper.isPendingEvolution(tableAfterFirst))

        val secondPass = new PaimonAnalysis(spark).apply(mergeAfterFirst)
        val mergeAfterSecond = secondPass.asInstanceOf[MergeIntoTable]
        val targetAfterSecond = PaimonRelation.getPaimonRelation(mergeAfterSecond.targetTable)
        val tableAfterSecond =
          targetAfterSecond.table
            .asInstanceOf[org.apache.paimon.spark.SparkTable]
            .getTable
            .asInstanceOf[org.apache.paimon.table.FileStoreTable]
        assert(tableAfterSecond.schema().id() == 1L)
        assert(mergeAfterSecond.resolved)

        val finalPlan = PaimonMergeInto(spark).apply(mergeAfterSecond)
        finalPlan.asInstanceOf[org.apache.spark.sql.execution.command.RunnableCommand].run(spark)
        checkAnswer(
          sql("SELECT id, payload.name, payload.added, extra FROM t"),
          Row(1, null, 10, "x"))
      }
    }
  }

  test("MERGE INTO with merge-schema and WHEN MATCHED on non-empty Data Evolution table") {
    withTable("target") {
      sql("""CREATE TABLE target (id INT, v STRING) USING paimon
            |TBLPROPERTIES (
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true'
            |)""".stripMargin)
      sql("INSERT INTO target VALUES (1, 'a'), (2, 'b')")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("""MERGE INTO target
              |USING (
              |  SELECT 1 AS id, 'a_new' AS v, named_struct('k', 10) AS extra
              |  UNION ALL
              |  SELECT 3 AS id, 'c' AS v, named_struct('k', 30) AS extra
              |) s
              |ON target.id = s.id
              |WHEN MATCHED THEN UPDATE SET *
              |WHEN NOT MATCHED THEN INSERT *""".stripMargin)
      }

      val persistedOptions = loadTable("target").schema().options()
      assert(!persistedOptions.containsKey("scan.snapshot-id"))
      assert(!persistedOptions.containsKey("scalar-index.search-mode"))
      checkAnswer(
        sql("SELECT id, v, extra.k FROM target ORDER BY id"),
        Seq(Row(1, "a_new", 10), Row(2, "b", null), Row(3, "c", 30))
      )
    }
  }

  private class StoreHookTable(wrapped: FileStoreTable, onFirstStore: () => Unit)
    extends DelegatedFileStoreTable(wrapped) {
    private var invoked = false

    override def store(): FileStore[_] = {
      if (!invoked) {
        invoked = true
        onFirstStore()
      }
      super.store()
    }

    override def copy(newOptions: java.util.Map[String, String]): FileStoreTable =
      wrapped.copy(newOptions)

    override def copy(newTableSchema: TableSchema): FileStoreTable =
      wrapped.copy(newTableSchema)

    override def copyWithoutTimeTravel(newOptions: java.util.Map[String, String]): FileStoreTable =
      wrapped.copyWithoutTimeTravel(newOptions)

    override def copyWithLatestSchema(): FileStoreTable = wrapped.copyWithLatestSchema()

    override def copyWithoutQueryAuth(): FileStoreTable = wrapped.copyWithoutQueryAuth()

    override def switchToBranch(branchName: String): FileStoreTable =
      wrapped.switchToBranch(branchName)
  }
}
