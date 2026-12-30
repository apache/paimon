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

import org.apache.paimon.spark.SparkTable
import org.apache.paimon.spark.catalyst.Compatibility
import org.apache.paimon.spark.catalyst.analysis.expressions.ExpressionHelper
import org.apache.paimon.spark.commands.{MergeIntoPaimonDataEvolutionTable, MergeIntoPaimonTable}
import org.apache.paimon.table.{FileStoreTable, Table}
import org.apache.paimon.table.PrimaryKeyTableUtils.validatePKUpsertDeletable

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{AssertTrue, Attribute, AttributeSet, EqualNullSafe, Expression, If, Literal, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.paimon.shims.SparkShimLoader

import scala.collection.JavaConverters._

/** A post-hoc resolution rule for MergeInto. */
case class PaimonMergeInto(spark: SparkSession)
  extends Rule[LogicalPlan]
  with RowLevelHelper
  with ExpressionHelper
  with MergeSchemaEvolutionHelper {

  override val operation: RowLevelOp = MergeInto

  def apply(plan: LogicalPlan): LogicalPlan = {
    // Spark 4.1 marks the plan analyzed before postHoc runs, bypassing `resolveOperators`. Pure
    // append-only tables on 4.1+ are handled earlier by `Spark41MergeIntoRewrite`.
    AnalysisHelper.allowInvokingTransformsInAnalyzer {
      plan.transformDown {
        case merge: MergeIntoTable
            if merge.resolved && PaimonRelation.isPaimonTable(merge.targetTable) &&
              !PaimonMergeActionTags.isAligned(merge) =>
          val relation = PaimonRelation.getPaimonRelation(merge.targetTable)
          var v2Table = relation.table.asInstanceOf[SparkTable]

          checkPaimonTable(v2Table.getTable)
          checkDeleteActionValidity(v2Table.getTable, merge)
          checkCondition(merge.mergeCondition)
          (merge.matchedActions ++ merge.notMatchedActions)
            .flatMap(_.condition)
            .foreach(checkCondition)

          val primaryKeys = v2Table.getTable.primaryKeys().asScala.toSeq
          if (primaryKeys.nonEmpty) {
            val updateActions = merge.matchedActions.collect { case a: UpdateAction => a }
            checkUpdateActionValidity(
              AttributeSet(relation.output),
              merge.mergeCondition,
              updateActions,
              primaryKeys)
          }

          // Evolve the target schema in memory before alignment so the aligned plan sees the new
          // columns; the commit is deferred to execution (the merge command's run).
          val (resolvedMerge, targetOutput) =
            evolveTargetIfNeeded(merge, relation, v2Table, spark, resolveNotMatchedBySourceActions)
              .map { case (m, r, t) => v2Table = t; (m, r.output) }
              .getOrElse((merge, relation.output))

          val aligned = alignAllMergeActions(resolvedMerge, targetOutput)

          if (!shouldFallbackToV1MergeInto(aligned)) {
            // Tag so the analyzer's idempotence re-run skips this node (V1 fallback is a different
            // node type and doesn't need the tag).
            PaimonMergeActionTags.markAligned(aligned)
          } else {
            buildV1Command(v2Table, resolvedMerge, aligned)
          }
      }
    }
  }

  private def buildV1Command(
      v2Table: SparkTable,
      resolvedMerge: MergeIntoTable,
      aligned: MergeIntoTable): LogicalPlan = {
    val notMatchedBySource = resolveNotMatchedBySourceActions(aligned)
    // Plan the row-level write on the branch the writer commits to, so a missing partition is
    // not widened to an older one by the chain-table fallback scan.
    val writeTable = rowLevelWriteTable(v2Table.getTable.asInstanceOf[FileStoreTable])
    val writeV2Table =
      if (writeTable eq v2Table.getTable) v2Table else SparkTable.of(writeTable)
    val writeTargetTable = resolvedMerge.targetTable.transform {
      case relation: DataSourceV2Relation => rowLevelWriteRelation(relation, writeTable)
    }
    if (writeTable.coreOptions().dataEvolutionEnabled()) {
      val partitionKeys = writeV2Table.getTable.partitionKeys().asScala.toSeq
      MergeIntoPaimonDataEvolutionTable(
        writeV2Table,
        writeTargetTable,
        resolvedMerge.sourceTable,
        resolvedMerge.mergeCondition,
        validatePartitionAssignments(aligned.matchedActions, partitionKeys),
        aligned.notMatchedActions,
        notMatchedBySource
      )
    } else {
      MergeIntoPaimonTable(
        writeV2Table,
        writeTargetTable,
        resolvedMerge.sourceTable,
        resolvedMerge.mergeCondition,
        aligned.matchedActions,
        aligned.notMatchedActions,
        notMatchedBySource
      )
    }
  }

  private def validatePartitionAssignments(
      actions: Seq[MergeAction],
      partitionKeys: Seq[String]): Seq[MergeAction] = {
    if (partitionKeys.isEmpty) {
      return actions
    }
    val resolver = conf.resolver
    actions.map {
      case action @ PaimonUpdateAction(condition, assignments) =>
        val validated = assignments.map {
          case Assignment(key: Attribute, value)
              if partitionKeys.exists(resolver(_, key.name)) && !key.semanticEquals(value) =>
            // Partial writes use the original file group's partition. Evaluate the assignment
            // for each matched row so an unchanged partition value remains valid.
            val message =
              Literal(s"Cannot change partition column '${key.name}' in Data Evolution MERGE.")
            val fail = new AssertTrue(Literal.FalseLiteral, message)
            Assignment(
              key,
              If(EqualNullSafe(key, value), key, Compatibility.cast(fail, key.dataType)))
          case assignment => assignment
        }
        PaimonMergeActionTags.carryFromStar(
          action,
          SparkShimLoader.shim.createUpdateAction(condition, validated))
      case action => action
    }
  }

  private def checkCondition(condition: Expression): Unit = {
    if (!condition.resolved) {
      throw new RuntimeException(s"Condition $condition should have been resolved.")
    }
    if (SubqueryExpression.hasSubquery(condition)) {
      throw new RuntimeException(s"Condition $condition with subquery can't be supported.")
    }
  }

  /**
   * A `WHEN MATCHED ... THEN DELETE` or `WHEN NOT MATCHED BY SOURCE ... THEN DELETE` clause emits
   * real [[org.apache.paimon.types.RowKind.DELETE]] records into the LSM tree (see
   * `MergeIntoPaimonTable.constructChangedRows`), so the target's merge engine has to be able to
   * consume them.
   *
   * Without this check a merge engine that rejects delete records -- `partial-update` without
   * `partial-update.remove-record-on-delete` -- accepts the write and commits a snapshot that later
   * makes the table unreadable: the failure only surfaces much later, in
   * `PartialUpdateMergeFunction#add`, at *read* time.
   *
   * This mirrors the validation Flink runs for SQL `DELETE`
   * (`SupportsRowLevelOperationFlinkTableSink#applyRowLevelDelete`) and the one
   * `DeleteFromPaimonTableCommand` already runs, so all three paths reject the same tables with the
   * same message.
   */
  private def checkDeleteActionValidity(table: Table, merge: MergeIntoTable): Unit = {
    // Tables without primary keys rewrite the touched files (or maintain deletion vectors) instead
    // of emitting delete records, so no merge engine is involved.
    if (table.primaryKeys().isEmpty) {
      return
    }
    val deletesRows = (merge.matchedActions ++ resolveNotMatchedBySourceActions(merge))
      .exists(_.isInstanceOf[DeleteAction])
    if (deletesRows) {
      validatePKUpsertDeletable(table)
    }
  }

  private def checkUpdateActionValidity(
      targetOutput: AttributeSet,
      mergeCondition: Expression,
      actions: Seq[UpdateAction],
      primaryKeys: Seq[String]): Unit = {
    lazy val isMergeConditionValid = {
      val mergeExpressions = splitConjunctivePredicates(mergeCondition)
      primaryKeys.forall {
        primaryKey => isUpdateExpressionToPrimaryKey(targetOutput, mergeExpressions, primaryKey)
      }
    }

    def isUpdateActionValid(action: UpdateAction): Boolean = {
      validUpdateAssignment(targetOutput, primaryKeys, action.assignments)
    }

    val valid = isMergeConditionValid || actions.forall(isUpdateActionValid)
    if (!valid) {
      throw new RuntimeException("Can't update the primary key column in update clause.")
    }
  }

  private def resolveNotMatchedBySourceActions(merge: MergeIntoTable): Seq[MergeAction] =
    SparkShimLoader.shim.notMatchedBySourceActions(merge)
}
