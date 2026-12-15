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

package org.apache.paimon.spark.commands

import org.apache.paimon.spark.{PaimonScan, PaimonSparkTestBase}
import org.apache.paimon.spark.PaimonMetrics.{RESULTED_TABLE_FILES, SCANNED_SNAPSHOT_ID, SKIPPED_TABLE_FILES}

import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation

class DataEvolutionIncrementalDiffStatsTest extends PaimonSparkTestBase {

  test("DE DIFF statistics pruning satisfies the partitioned table full scan guard") {
    withTable("t_diff_stats") {
      sql("""CREATE TABLE t_diff_stats (id INT, p INT) PARTITIONED BY (p)
            |TBLPROPERTIES ('bucket'='-1','row-tracking.enabled'='true',
            |'data-evolution.enabled'='true','write-only'='true',
            |'file.format'='parquet','metadata.stats-mode'='full')""".stripMargin)
      sql("INSERT INTO t_diff_stats VALUES (1, 1), (2, 2)")
      sql("INSERT INTO t_diff_stats VALUES (3, 1), (4, 2)")

      withSparkSQLConf("spark.paimon.read.allow.fullScan" -> "false") {
        val diff = spark.read
          .option("incremental-between", "1,2")
          .option("incremental-between-scan-mode", "diff")
          .table("t_diff_stats")
        val filtered = diff.where("id = 999")
        assert(filtered.collect().isEmpty)

        val scan = filtered.queryExecution.optimizedPlan.collectFirst {
          case relation: DataSourceV2ScanRelation => relation.scan.asInstanceOf[PaimonScan]
        }.get
        val metrics =
          scan.reportDriverMetrics().map(metric => metric.name() -> metric.value()).toMap
        assert(metrics(SKIPPED_TABLE_FILES) == 2L)
        assert(metrics(RESULTED_TABLE_FILES) == 0L)
        assert(metrics(SCANNED_SNAPSHOT_ID) == 2L)

        val error = intercept[Exception] {
          diff.collect()
        }
        assert(error.getMessage.contains("Full scan is not supported."))
      }
    }
  }

  test("DE deletion-only DIFF has no files to read with the full scan guard enabled") {
    withTable("t_diff_delete") {
      sql("""CREATE TABLE t_diff_delete (id INT, p INT) PARTITIONED BY (p)
            |TBLPROPERTIES ('bucket'='-1','row-tracking.enabled'='true',
            |'data-evolution.enabled'='true','write-only'='true',
            |'deletion-vectors.enabled'='true','file.format'='parquet',
            |'metadata.stats-mode'='full')""".stripMargin)
      sql("INSERT INTO t_diff_delete VALUES (1, 1), (2, 1), (3, 2), (4, 2)")
      sql("DELETE FROM t_diff_delete WHERE id = 1")

      withSparkSQLConf("spark.paimon.read.allow.fullScan" -> "false") {
        val diff = spark.read
          .option("incremental-between", "1,2")
          .option("incremental-between-scan-mode", "diff")
          .table("t_diff_delete")
        assert(diff.where("id = 999").collect().isEmpty)
      }
    }
  }
}
