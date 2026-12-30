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

import org.apache.paimon.spark.{PaimonSparkTestBase, PrefetchPartition}
import org.apache.paimon.table.source.DataSplit

import scala.collection.JavaConverters._

abstract class PrefetchingSplitReaderTestBase extends PaimonSparkTestBase {
  test("parallel input keeps data, nulls and input file paths") {
    withTable("t") {
      sql(
        "CREATE TABLE t (id BIGINT, grp INT, p INT) USING paimon PARTITIONED BY (p) TBLPROPERTIES ('file.format'='parquet')")
      sql(
        "INSERT INTO t SELECT id, IF(id%5=0,NULL,cast(id%17 as int)), cast(id % 16 as int) FROM range(12345, 119692, 1, 1)")
      withSparkSQLConf("spark.sql.files.minPartitionNum" -> "1") {
        val query = "SELECT id, grp, p, input_file_name() FROM t WHERE grp is null or grp > 10"
        def shape = getPaimonScan(query).inputPartitions
        assert(!shape.exists(_.isInstanceOf[PrefetchPartition]))
        val base = spark.sql(query).collect().toList.sortBy(_.getLong(0))
        assert(base.map(_.getString(3)).distinct.size == 16)
        for (depth <- Seq(1, 2, 8))
          withSparkSQLConf("spark.paimon.read.parquet.prefetch" -> depth.toString) {
            val grouped = shape.collect { case p: PrefetchPartition => p }
            assert(grouped.nonEmpty && grouped.forall(p => p.depth <= 3 && p.depth < p.splits.size))
            val metadata = getPaimonScan("SELECT id, __paimon_file_path FROM t")
            assert(!metadata.inputPartitions.exists(_.isInstanceOf[PrefetchPartition]))
            val fetched = spark.sql(query).collect().toList.sortBy(_.getLong(0))
            assert(fetched == base)
            assert(spark.sql(query + " LIMIT 2").collect().length == 2)
          }
        assert(!shape.exists(_.isInstanceOf[PrefetchPartition]))
      }
    }
  }

  test("prefetch individual files packed into one unpartitioned split") {
    withTable("t") {
      sql("CREATE TABLE t (id BIGINT) USING paimon TBLPROPERTIES ('file.format'='parquet')")
      sql("INSERT INTO t SELECT id FROM range(0,64,1,1)")
      sql("INSERT INTO t SELECT id FROM range(64,128,1,1)")
      withSparkSQLConf("spark.sql.files.minPartitionNum" -> "1") {
        val query = "SELECT id, input_file_name() FROM t"
        val packed = getPaimonScan(query).inputPartitions
        assert(packed.size == 1 && packed.head.splits.size == 1)
        val expected = spark.sql(query).collect().toList.sortBy(_.getLong(0))
        assert(expected.size == 128 && expected.map(_.getString(1)).distinct.size == 2)
        withSparkSQLConf("spark.paimon.read.parquet.prefetch" -> "2") {
          val parts = getPaimonScan(query).inputPartitions
          assert(parts.size == 1 && parts.head.isInstanceOf[PrefetchPartition], parts)
          assert(parts.head.splits.size == 2)
          assert(spark.sql(query).collect().toList.sortBy(_.getLong(0)) == expected)
          assert(
            !getPaimonScan(query)
              .copy(pushedLimit = Some(4))
              .inputPartitions
              .exists(_.isInstanceOf[PrefetchPartition]))
        }
      }
    }
  }

  test("prefetch preserves file order and task boundaries across packed files") {
    withTable("t") {
      sql("""CREATE TABLE t (id BIGINT) USING paimon
            |TBLPROPERTIES ('file.format'='parquet', 'write-only'='true')""".stripMargin)
      (0 until 6).foreach(i => sql(s"INSERT INTO t VALUES ($i)"))
      val query = "SELECT id FROM t"
      def layout = getPaimonScan(query).inputPartitions.map {
        partition =>
          partition.splits.flatMap(_.asInstanceOf[DataSplit].dataFiles().asScala.map(_.fileName()))
      }
      val key = "spark.paimon.read.parquet.prefetch"
      withSparkSQLConf("spark.sql.files.minPartitionNum" -> "2") {
        val before = layout
        assert(before.size > 1 && before.exists(_.size > 1))
        val rows = spark.sql(query).collect().toList
        withSparkSQLConf(key -> "2") {
          assert(layout == before)
          assert(getPaimonScan(query).inputPartitions.exists(_.isInstanceOf[PrefetchPartition]))
          assert(spark.sql(query).collect().toList == rows)
        }
        withSparkSQLConf(key -> "-1") {
          val error = intercept[IllegalArgumentException](getPaimonScan(query).inputPartitions)
          assert(error.getMessage.contains(key))
        }
      }
    }
  }
}
