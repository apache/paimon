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

import org.apache.paimon.spark.catalyst.analysis.RowLevelHelper.charKeyWriteback
import org.apache.paimon.spark.catalyst.analysis.expressions.ExpressionHelper
import org.apache.paimon.spark.commands.{UpdatePaimonDataEvolutionTableCommand, UpdatePaimonTableCommand}
import org.apache.paimon.spark.schema.PaimonMetadataColumn.charPrimaryKeysForWriteback
import org.apache.paimon.table.FileStoreTable

import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression}
import org.apache.spark.sql.catalyst.expressions.Literal.TrueLiteral
import org.apache.spark.sql.catalyst.plans.logical.{AnalysisHelper, LogicalPlan, UpdateTable}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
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

              // Align against `u.table.output`: for CHAR/VARCHAR columns the analyzer adds a
              // `readSidePadding` Project whose output has different exprIds than `relation`, and
              // the parsed assignment keys reference the Project's attributes. Order matches
              // `relation.output` 1:1, so the subsequent zip stays correct.
              val assignmentUtils = new PaimonAssignmentUtils(table.name)
              lazy val alignedAssignments = assignmentUtils.alignUpdateAssignments(
                u.table.output,
                assignments,
                fromStar = false,
                mergeSchemaEnabled = false)
              lazy val alignedUpdateTable = u.copy(assignments = alignedAssignments)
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
                // V1 commands plan on the relation below the padding Project, so their
                // expressions must reference the relation's attributes.
                val toRelationAttributes =
                  relationAttributeRewriter(u.table.output, relation.output)
                val charKeys =
                  if (dataEvolutionEnabled) Set.empty[String]
                  else charPrimaryKeysForWriteback(paimonTable)
                if (charKeys.nonEmpty) {
                  preserveCharKeys(
                    u,
                    relation,
                    paimonTable,
                    charKeys,
                    toRelationAttributes,
                    assignmentUtils)
                } else {
                  // TODO(#12101): write back the stored value of a CHAR partition column
                  // outside the primary key when it is assigned to itself.
                  val padded = readSidePaddedColumns(u.table, relation)
                  val pad = padReads(padded) _
                  val v1Assignments = if (padded.isEmpty) {
                    alignedAssignments
                  } else {
                    assignmentUtils.alignUpdateAssignments(
                      u.table.output,
                      assignments.map(a => a.copy(value = pad(a.value))),
                      fromStar = false,
                      mergeSchemaEnabled = false)
                  }
                  val expressions =
                    v1Assignments.map(a => toRelationAttributes(a.value)).zip(relation.output)
                  val v1Condition = toRelationAttributes(pad(condition.getOrElse(TrueLiteral)))
                  if (dataEvolutionEnabled) {
                    UpdatePaimonDataEvolutionTableCommand(relation, table, v1Condition, expressions)
                  } else {
                    UpdatePaimonTableCommand(relation, paimonTable, v1Condition, expressions)
                  }
                }
              }

            case _ =>
              throw new RuntimeException("Update Operation is only supported for FileStoreTable.")
          }
      }
    }
  }

  private def preserveCharKeys(
      update: UpdateTable,
      relation: DataSourceV2Relation,
      table: FileStoreTable,
      charKeys: Set[String],
      toRelation: Expression => Expression,
      assignmentUtils: PaimonAssignmentUtils): UpdatePaimonTableCommand = {
    val padded = readSidePaddedColumns(update.table, relation)
    val partitions = table.partitionKeys().asScala.toSet
    val dataKeys = charKeys -- partitions
    val (scan, writeKey) =
      if (dataKeys.nonEmpty) charKeyWriteback(relation, table)
      else (relation, (_: Attribute, value: Expression) => value)
    val pad = padReads(padded) _
    // TODO(#12101): write back the stored value of a CHAR partition column outside
    // the primary key when it is assigned to itself.
    val assignments = update.assignments.map(a => a.copy(value = pad(a.value)))
    val aligned = assignmentUtils.alignUpdateAssignments(
      update.table.output,
      assignments,
      fromStar = false,
      mergeSchemaEnabled = false)
    val expressions = aligned.zip(relation.output).map {
      case (assignment, attr) =>
        val value = if (dataKeys.contains(attr.name)) {
          // UPDATE validation has already ruled out changing primary keys. Read the key as
          // stored so both the write key and its bucket match the row read by the scan.
          writeKey(attr, attr)
        } else if (
          charKeys.contains(attr.name) || assignment.key.semanticEquals(assignment.value)
        ) {
          attr
        } else {
          toRelation(assignment.value)
        }
        (value, attr)
    }
    UpdatePaimonTableCommand(
      scan,
      table,
      toRelation(padScanCondition(update.condition.getOrElse(TrueLiteral), padded, partitions)),
      expressions)
  }
}
