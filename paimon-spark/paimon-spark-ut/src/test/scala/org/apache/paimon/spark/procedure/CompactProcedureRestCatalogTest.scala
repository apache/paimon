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

package org.apache.paimon.spark.procedure

import org.apache.paimon.Snapshot
import org.apache.paimon.spark.PaimonSparkTestWithRestCatalogBase

import org.apache.spark.sql.Row
import org.assertj.core.api.Assertions.assertThat

import scala.collection.JavaConverters._

class CompactProcedureRestCatalogTest extends PaimonSparkTestWithRestCatalogBase {

  test(
    "Paimon Procedure: multi-batch compact falls back to single-batch on a version-managed catalog") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT)
                  |TBLPROPERTIES (
                  |  'bucket'='-1',
                  |  'write-only'='true',
                  |  'compaction.min.file-num'='2',
                  |  'compaction.multi-batch.enabled'='true')
                  |""".stripMargin)
      (0 until 4).foreach(id => spark.sql(s"INSERT INTO T VALUES ($id)"))

      val table = loadTable("T")
      val snapshots = table.snapshotManager()
      val snapshotBefore = snapshots.latestSnapshotId()
      assertThat(snapshotBefore).isEqualTo(4L)

      // With file-num-limit=2 a filesystem-managed table would commit two batches. A
      // version-managed catalog falls back to one single-batch scan and a single commit.
      spark.sql("CALL sys.compact(table => 'T', options => 'compaction.file-num-limit=2')")

      val compactSnapshots =
        (snapshotBefore + 1L to snapshots.latestSnapshotId())
          .map(snapshots.snapshot(_))
          .filter(_.commitKind() == Snapshot.CommitKind.COMPACT)
      assertThat(compactSnapshots.size).isEqualTo(1)
      assertThat(table.newSnapshotReader.read.dataSplits.asScala.flatMap(_.dataFiles.asScala).size)
        .isEqualTo(3)
      checkAnswer(spark.sql("SELECT * FROM T"), (0 until 4).map(Row(_)))
    }
  }
}
