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

package org.apache.paimon.spark.catalyst.analysis

import org.apache.paimon.spark.commands.DeleteFromPaimonTableCommand
import org.apache.paimon.table.FileStoreTable

import org.apache.spark.sql.catalyst.expressions.{And, AttributeReference, Expression}
import org.apache.spark.sql.catalyst.plans.logical.{AnalysisHelper, DeleteFromTable, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.types.CharType

import scala.collection.JavaConverters._

object PaimonDeleteTable extends Rule[LogicalPlan] with RowLevelHelper {

  override val operation: RowLevelOp = Delete

  override def apply(plan: LogicalPlan): LogicalPlan = {
    // Spark 4.1 moved RewriteDeleteFromTable from the "DML rewrite" batch into the main Resolution
    // batch, which marks the plan analyzed before the Post-Hoc Resolution batch runs.
    // `plan.resolveOperators` then short-circuits on the already-analyzed DELETE node and the
    // physical planner rejects it with "Table does not support DELETE FROM". Use `transformDown`
    // (which unconditionally visits every node) guarded by
    // `AnalysisHelper.allowInvokingTransformsInAnalyzer` so the in-analyzer assertion does not
    // trip.
    AnalysisHelper.allowInvokingTransformsInAnalyzer {
      plan.transformDown {
        case d @ DeleteFromTable(PaimonRelation(table), condition)
            if d.resolved && shouldFallbackToV1Delete(table, condition) =>
          checkPaimonTable(table.getTable)

          table.getTable match {
            case paimonTable: FileStoreTable =>
              val relation = PaimonRelation.getPaimonRelation(d.table)
              if (
                paimonTable.coreOptions().dataEvolutionEnabled()
                && !paimonTable.coreOptions().deletionVectorsEnabled()
              ) {
                throw new RuntimeException(
                  "Can only perform deletion operation on data evolution tables with DeletionVector enabled.")
              }
              // The command plans on `relation`; for a CHAR column the condition references the
              // `readSidePadding` Project over it. The column is read padded, as a SELECT reads it.
              // But when a non-partition condition triggers the row-level path, the partition filter
              // pushdown uses the stored (unpadded) value, which differs from SELECT's padded read.
              // Skip partition filter pushdown to keep them consistent.
              val partitionKeys = paimonTable.partitionKeys().asScala.toSeq
              val padded =
                readSidePaddedColumns(d.table, relation, partitionKeys)
              val v1Condition = relationAttributeRewriter(d.table.output, relation.output)(
                padReads(padded)(condition))
              val useRowLevelOnly =
                hasCharVarcharPartitionCondition(d.table, relation, partitionKeys, condition)
              DeleteFromPaimonTableCommand(relation, paimonTable, v1Condition, useRowLevelOnly)

            case _ =>
              throw new RuntimeException("Delete Operation is only supported for FileStoreTable.")
          }
      }
    }
  }
}
