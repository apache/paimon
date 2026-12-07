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

import org.apache.paimon.spark.catalyst.analysis.expressions.ExpressionHelper
import org.apache.paimon.spark.commands.{UpdatePaimonDataEvolutionTableCommand, UpdatePaimonTableCommand}
import org.apache.paimon.table.FileStoreTable

import org.apache.spark.sql.catalyst.expressions.Literal.TrueLiteral
import org.apache.spark.sql.catalyst.plans.logical.{AnalysisHelper, LogicalPlan, UpdateTable}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.paimon.shims.SparkShimLoader

import scala.collection.JavaConverters._

object PaimonUpdateTable extends Rule[LogicalPlan] with RowLevelHelper with ExpressionHelper {

  private val ALIGNED = TreeNodeTag[Boolean]("paimon.update.aligned")

  override val operation: RowLevelOp = Update

  override def apply(plan: LogicalPlan): LogicalPlan = {
    // Spark 4.1 marks the plan analyzed before postHoc runs, so `resolveOperators` would
    // short-circuit. Use `transformDown` under `allowInvokingTransformsInAnalyzer` instead.
    AnalysisHelper.allowInvokingTransformsInAnalyzer {
      plan.transformDown {
        case u @ UpdateTable(PaimonRelation(table), assignments, condition)
            if u.resolved && !u.getTagValue(ALIGNED).contains(true) =>
          checkPaimonTable(table.getTable)

          table.getTable match {
            case paimonTable: FileStoreTable =>
              val relation = PaimonRelation.getPaimonRelation(u.table)

              val primaryKeys = paimonTable.primaryKeys().asScala.toSeq
              if (!validUpdateAssignment(u.table.outputSet, primaryKeys, assignments)) {
                throw new RuntimeException("Can't update the primary key column.")
              }

              // Align against `u.table.output`: for a CHAR column the analyzer adds a
              // `readSidePadding` Project whose output has different exprIds than `relation`, and
              // the parsed assignment keys reference the Project's attributes. Order matches
              // `relation.output` 1:1, so the subsequent zip stays correct.
              val alignedAssignments = PaimonAssignmentUtils.alignUpdateAssignments(
                u.table.output,
                assignments,
                fromStar = false,
                mergeSchemaEnabled = false)
              val alignedUpdateTable = u.copy(assignments = alignedAssignments)

              // The V1 commands plan on `relation` directly, without that Project, so the aligned
              // values and the condition must reference `relation.output`: an attribute of the
              // padding Project (an untouched CHAR column, or a CHAR column read by the condition
              // or an assignment value) would otherwise be unresolvable there. What the statement
              // reads is padded as a SELECT pads it; unassigned columns keep their stored values.
              val padded =
                readSidePaddedColumns(u.table, relation, paimonTable.partitionKeys().asScala.toSeq)
              val v1Assignments =
                if (padded.isEmpty) {
                  alignedAssignments
                } else {
                  PaimonAssignmentUtils.alignUpdateAssignments(
                    u.table.output,
                    assignments.map(a => a.copy(value = padReads(padded)(a.value))),
                    fromStar = false,
                    mergeSchemaEnabled = false)
                }
              val toRelationAttributes = relationAttributeRewriter(u.table.output, relation.output)
              val alignedExpressions =
                v1Assignments.map(a => toRelationAttributes(a.value)).zip(relation.output)
              val v1Condition =
                toRelationAttributes(padReads(padded)(condition.getOrElse(TrueLiteral)))
              val dataEvolutionEnabled = paimonTable.coreOptions().dataEvolutionEnabled()

              if (dataEvolutionEnabled) {
                // The rewritten files keep the original row ids, which are derived from the
                // file's firstRowId per partition; moving a row to another partition would need
                // re-assigned row ids (delete + insert semantics).
                val partitionKeys = paimonTable.partitionKeys().asScala.toSeq
                if (!validUpdateAssignment(u.table.outputSet, partitionKeys, assignments)) {
                  throw new RuntimeException(
                    "Update to partition columns is not supported for data evolution tables.")
                }
              }

              if (!shouldFallbackToV1Update(table, alignedUpdateTable)) {
                if (dataEvolutionEnabled) {
                  // Data-evolution tables do not currently expose Spark V2 row-level operations.
                  // Keep this guard in case capability rules change; this branch intentionally
                  // implements only V1 data-evolution UPDATE.
                  throw new RuntimeException(
                    "Update operation is not supported when data evolution is enabled yet.")
                }
                // Metadata columns can already be in the table output when the condition uses
                // them. Honor Spark's update policy instead of preserving their old values.
                val v2UpdateTable = alignedUpdateTable.copy(
                  assignments = SparkShimLoader.shim.resolveUpdateMetadata(alignedAssignments))
                // Spark re-applies post-hoc rules to check idempotence before the V2 rewrite.
                // Avoid rebuilding struct values and metadata assignments on that second pass.
                v2UpdateTable.setTagValue(ALIGNED, true)
                v2UpdateTable
              } else {
                if (dataEvolutionEnabled) {
                  UpdatePaimonDataEvolutionTableCommand(
                    relation,
                    table,
                    v1Condition,
                    alignedExpressions)
                } else {
                  UpdatePaimonTableCommand(relation, paimonTable, v1Condition, alignedExpressions)
                }
              }

            case _ =>
              throw new RuntimeException("Update Operation is only supported for FileStoreTable.")
          }
      }
    }
  }
}
