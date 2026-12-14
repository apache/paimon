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

import org.apache.paimon.data.{GenericRow, InternalRow}
import org.apache.paimon.fs.Path
import org.apache.paimon.reader.FileRecordIterator
import org.apache.paimon.spark.{PaimonColumnarBatch, PaimonSparkTestBase, RowBatch}
import org.apache.paimon.types.{DataTypes, RowType}
import org.apache.paimon.utils.RoaringBitmap32

import org.apache.spark.sql.execution.ColumnarToRowExec

abstract class PaimonColumnarBatchTestBase extends PaimonSparkTestBase {
  private val vectorized = "spark.paimon.read.parquet.vectorized.enabled"

  private def columnar(query: String): Boolean =
    getPaimonScan(query).toBatch.isInstanceOf[PaimonColumnarBatch]

  test("read flat Parquet columns with file names across batches and partitions") {
    withTable("t") {
      sql("""CREATE TABLE t (id BIGINT, v STRING, s DECIMAL(7,2), b DECIMAL(27,6),
            |  g INT, d DATE, f BOOLEAN, x DOUBLE, p INT)
            |USING paimon PARTITIONED BY (p) TBLPROPERTIES ('file.format'='parquet')""".stripMargin)
      sql("""INSERT INTO t SELECT id, IF(id % 7 = 0, NULL, concat('测试', id)),
            |  IF(id % 3 = 0, NULL, CAST((id - 3100) / 100 AS DECIMAL(7,2))),
            |  CAST(100000000000000000000 + id AS DECIMAL(27,6)), CAST(id%13 AS INT),
            |  DATE '2002-04-05', id%2 = 0, CAST(id/3 AS DOUBLE), CAST(id%6 AS INT)
            |  FROM range(0, 65891, 1, 1)""".stripMargin)
      withSparkSQLConf("spark.sql.files.minPartitionNum" -> "1") {
        val query = "SELECT *, input_file_name() FROM t WHERE g > 5 OR v IS NULL"
        def result = spark.sql(query).collect().toList.sortBy(_.getLong(0))
        assert(!columnar(query))
        val expected = result
        assert(expected.map(_.getString(9)).distinct.size == 6)
        for (depth <- Seq("0", "2")) {
          withSparkSQLConf(vectorized -> "true", "spark.paimon.read.parquet.prefetch" -> depth) {
            assert(columnar(query))
            assert(
              spark
                .sql(query)
                .queryExecution
                .executedPlan
                .find(_.isInstanceOf[ColumnarToRowExec])
                .isDefined)
            assert(result == expected)
            assert(spark.sql(query + " LIMIT 3").collect().length == 3)
            assert(!columnar("SELECT __paimon_file_path, id FROM t"))
          }
        }
      }
    }
  }

  test("keep small primitive types and nulls across filtered partitions") {
    withTable("t") {
      sql("""CREATE TABLE t (i BIGINT, b TINYINT, s SMALLINT, v FLOAT, p INT)
            |USING paimon PARTITIONED BY (p) TBLPROPERTIES ('file.format'='parquet')""".stripMargin)
      sql("""INSERT INTO t SELECT id, IF(id%7=0,NULL,CAST(50-id%100 AS TINYINT)),
            |CAST(id%1024-512 AS SMALLINT), IF(id%13=0,NULL,CAST(id/3 AS FLOAT)),
            |CAST(id%5 AS INT) FROM range(0, 12785, 1, 1)""".stripMargin)
      val query = "SELECT p, v, s, b, i FROM t WHERE p=3 AND (b<0 OR v IS NULL)"
      def result = spark.sql(query).collect().toList.sortBy(_.getLong(4))
      val expected = result
      assert(expected.nonEmpty)
      withSparkSQLConf(vectorized -> "true", "spark.paimon.read.parquet.prefetch" -> "2") {
        assert(columnar(query))
        assert(result == expected)
      }
    }
  }

  test("apply casts and bitmap filters before returning a columnar result") {
    withTable("t") {
      sql("""CREATE TABLE t (k INT, g INT, v STRING) USING paimon
            |TBLPROPERTIES ('file.format'='parquet','file-index.bitmap.columns'='g')""".stripMargin)
      sql("""INSERT INTO t SELECT CAST(id AS INT), CAST(id%5 AS INT), CAST(id AS STRING)
            |FROM range(0, 17301, 1, 1)""".stripMargin)
      sql("ALTER TABLE t ALTER COLUMN k TYPE BIGINT")
      sql("INSERT INTO t VALUES (9999999999, 3, 'new'), (2, 0, 'skip')")
      val query = "SELECT k, g, v, input_file_name() FROM t WHERE g=3"
      def result = spark.sql(query).collect().toList.sortBy(_.getLong(0))
      val expected = result
      assert(expected.size == 3461 && expected.last.getLong(0) == 9999999999L)
      withSparkSQLConf(vectorized -> "true") {
        assert(columnar(query))
        assert(result == expected)
      }
    }
  }

  test("keep non-flat and primary-key tables on the row path") {
    withTable("t", "pk") {
      sql("CREATE TABLE t (i INT, a ARRAY<INT>) USING paimon")
      sql("CREATE TABLE pk (i INT, k INT) USING paimon TBLPROPERTIES ('primary-key'='i')")
      sql("INSERT INTO t VALUES (1, array(2, 3))")
      sql("INSERT INTO pk VALUES (1,1), (2,2)")
      withSparkSQLConf(vectorized -> "true") {
        assert(!columnar("SELECT * FROM t"))
        assert(!columnar("SELECT * FROM pk"))
      }
    }
  }

  test("materialize selected positions across fallback batches") {
    val source = new FileRecordIterator[InternalRow] {
      private var pos = -1
      override def returnedPosition(): Long = pos.toLong
      override def filePath(): Path = new Path("data")
      override def next(): InternalRow = {
        pos += 1
        if (pos >= 5010) null else GenericRow.of(Integer.valueOf(pos))
      }
      override def releaseBatch(): Unit = ()
    }
    val rows = source.selection(RoaringBitmap32.bitmapOfRange(3L, 4900L))
    val fallback = new RowBatch(RowType.of(DataTypes.INT()))
    var next = 3
    do {
      val batch = fallback.fill(rows)
      for (i <- 0 until batch.getNumRows) {
        assert(batch.getInt(i, 0) == next)
        next += 1
      }
    } while (!fallback.exhausted)
    assert(next == 4900)
  }
}
