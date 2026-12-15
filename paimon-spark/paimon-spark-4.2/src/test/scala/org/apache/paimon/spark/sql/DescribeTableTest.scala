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

import org.apache.paimon.spark.{SparkCatalog, SparkTable}

import org.apache.spark.SparkConf
import org.apache.spark.sql.connector.catalog.{Identifier, Table}
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.util.CaseInsensitiveStringMap

class DescribeTableTest extends DescribeTableTestBase {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.catalog.describe_partition", classOf[DescribePartitionTestCatalog].getName)
    .set("spark.sql.catalog.describe_partition.warehouse", tempDBDir.getCanonicalPath)

  test("DESCRIBE FORMATTED PARTITION skips the table scan") {
    withTable("partition_stats") {
      sql("CREATE TABLE partition_stats (id INT, p INT) PARTITIONED BY (p)")
      sql("INSERT INTO partition_stats VALUES (1, 1), (2, 2), (3, 2)")

      val partition =
        sql(s"DESCRIBE FORMATTED describe_partition.$dbName0.partition_stats PARTITION (p = 1)")
          .collect()
          .map(row => row.getString(0) -> row.getString(1))
          .toMap
      assert(!partition.contains("Statistics"))
      assert(partition("Partition Statistics").matches("""\d+ bytes, 1 rows"""))
      assert(partition("Created Time") != "UNKNOWN")
      assert(partition.contains("# Metadata Columns"))

      val table = sql("DESCRIBE EXTENDED partition_stats")
        .where("col_name = 'Statistics'")
        .collect()
      assert(table.length == 1)
      assert(table.head.getString(1).matches("""\d+ bytes, 3 rows"""))
    }
  }
}

private[sql] class DescribePartitionTestCatalog extends SparkCatalog {

  override def loadTable(ident: Identifier): Table = super.loadTable(ident) match {
    case table: SparkTable =>
      new SparkTable(table.table) {
        override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
          throw new AssertionError("Partition description opened a table scan")
      }
    case table => table
  }
}
