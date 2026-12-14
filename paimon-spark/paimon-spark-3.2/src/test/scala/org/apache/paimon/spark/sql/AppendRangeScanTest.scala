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

import org.apache.paimon.globalindex.IndexedSplit
import org.apache.paimon.spark.{PaimonColumnarBatch, PaimonSparkTestBase}

class AppendRangeScanTest extends PaimonSparkTestBase {

  test("parallel scan keeps exact file positions including the last partial page") {
    withTable("t") {
      sql(
        "CREATE TABLE t (id BIGINT, grp INT) USING paimon TBLPROPERTIES ('file.format'='parquet')")
      sql(
        "INSERT INTO t SELECT id, IF(id % 5=0, NULL, CAST(id % 11 AS INT)) FROM range(12347, 24694, 1, 1)")
      val query = "SELECT id, grp FROM t WHERE grp IS NULL OR grp >= 3"
      def sliced(scan: org.apache.paimon.spark.PaimonScan): Boolean =
        scan.inputPartitions.exists(_.splits.exists(_.isInstanceOf[IndexedSplit]))
      assert(!sliced(getPaimonScan(query)))
      withSparkSQLConf("spark.sql.paimon.parquet.targetRowsPerTask" -> "12347") {
        assert(!sliced(getPaimonScan(query)))
      }
      val before = spark.sql(query).collect().sortBy(_.getLong(0))
      withSparkSQLConf("spark.sql.paimon.parquet.targetRowsPerTask" -> "2000") {
        val scan = getPaimonScan(query)
        assert(!sliced(scan.copy(pushedLimit = Some(10))))
        assert(!sliced(getPaimonScan("SELECT id, __paimon_file_path FROM t")))
        val parts = scan.inputPartitions
        assert(
          parts.length > 1 && parts.forall(_.splits.head.isInstanceOf[IndexedSplit]),
          parts.toString)
        assert(parts.map(_.splits.head.rowCount()).sum == 12347)
        val after = spark.sql(query).collect().sortBy(_.getLong(0))
        assert(before.toList == after.toList)
        withSparkSQLConf(
          "spark.sql.paimon.vectorized" -> "true",
          "spark.sql.paimon.parquet.prefetch" -> "2") {
          val indexed = getPaimonScan(query)
          assert(sliced(indexed))
          assert(!indexed.toBatch.isInstanceOf[PaimonColumnarBatch])
          assert(before.toList == spark.sql(query).collect().sortBy(_.getLong(0)).toList)
        }
        val all = spark.sql("SELECT id FROM t").collect().map(_.getLong(0)).sorted
        assert(all.sameElements((12347L until 24694L).toArray[Long]))
      }
    }
  }
}
