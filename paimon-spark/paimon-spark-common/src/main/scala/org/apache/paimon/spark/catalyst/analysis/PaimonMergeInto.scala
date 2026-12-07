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
import org.apache.paimon.spark.catalyst.analysis.expressions.ExpressionHelper
import org.apache.paimon.spark.commands.{MergeIntoPaimonDataEvolutionTable, MergeIntoPaimonTable}
import org.apache.paimon.table.PrimaryKeyTableUtils.validatePKUpsertDeletable
import org.apache.paimon.table.Table

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, AttributeSet, Expression, ExprId, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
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
        case m: MergeIntoTable
            if m.resolved && PaimonRelation.isPaimonTable(m.targetTable) &&
              !PaimonMergeActionTags.isAligned(m) =>
          val paddedRelation = PaimonRelation.getPaimonRelation(m.targetTable)
          val unwrapped = unwrapReadSidePadding(m, paddedRelation)
          val (merge, relation) = unwrapped.getOrElse((m, paddedRelation))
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

          // The V1 commands read the target's CHAR columns as stored; pad what the MERGE reads,
          // as a SELECT does. After the primary-key check, which looks for bare attributes.
          val padded = readSidePaddedColumns(
            m.targetTable,
            paddedRelation,
            v2Table.getTable.partitionKeys().asScala.toSeq)
          val paddedMerge = padMergeReads(merge, padded)

          // Evolve the target schema in memory before alignment so the aligned plan sees the new
          // columns; the commit is deferred to execution (the merge command's run).
          val (resolvedMerge, targetRelation) =
            evolveTargetIfNeeded(
              paddedMerge,
              relation,
              v2Table,
              spark,
              resolveNotMatchedBySourceActions)
              .map { case (m, r, t) => v2Table = t; (m, r) }
              .getOrElse((paddedMerge, relation))

          val aligned = alignAllMergeActions(resolvedMerge, targetRelation.output)

          if (!shouldFallbackToV1MergeInto(aligned)) {
            // Tag so the analyzer's idempotence re-run skips this node (V1 fallback is a different
            // node type and doesn't need the tag).
            PaimonMergeActionTags.markAligned(aligned)
          } else {
            val v1Merge =
              if (unwrapped.isDefined) withCleanedRelation(aligned, targetRelation) else aligned
            buildV1Command(v2Table, v1Merge)
          }
      }
    }
  }

  /**
   * For a CHAR column the analyzer reads the target through a `readSidePadding` Project over a copy
   * of the relation without the declared types in its metadata, and the MERGE references the
   * Project's attributes. The V1 commands plan on the relation, so replace the Project with the
   * relation, its attributes carrying the Project's metadata, and rebind the MERGE to them. None
   * when the target has no such Project.
   */
  private def unwrapReadSidePadding(
      merge: MergeIntoTable,
      relation: DataSourceV2Relation): Option[(MergeIntoTable, DataSourceV2Relation)] = {
    val paddedOutput = merge.targetTable.output
    if (paddedOutput.map(_.exprId) == relation.output.map(_.exprId)) {
      None
    } else {
      val restoredOutput = relation.output.zip(paddedOutput).map {
        case (attr, padded) => attr.withMetadata(padded.metadata)
      }
      val restored =
        SparkShimLoader.shim.copyDataSourceV2Relation(relation, relation.table, restoredOutput)
      val unwrapped = merge
        .transformDown { case p: Project if p.child eq relation => restored }
        .asInstanceOf[MergeIntoTable]
      val rebind = relationAttributeRewriter(paddedOutput, unwrapped.targetTable.output)
      Some((unwrapped.mapExpressions(rebind).asInstanceOf[MergeIntoTable], restored))
    }
  }

  /** Pads the conditions and assigned values of `merge`; assignment keys are left as they are. */
  private def padMergeReads(
      merge: MergeIntoTable,
      padded: Map[ExprId, Expression]): MergeIntoTable = {
    if (padded.isEmpty) {
      merge
    } else {
      val shim = SparkShimLoader.shim
      val pad = padReads(padded) _
      def padValues(assignments: Seq[Assignment]): Seq[Assignment] =
        assignments.map(a => a.copy(value = pad(a.value)))
      def padAction(action: MergeAction): MergeAction = {
        val rebuilt = action match {
          case DeleteAction(condition) => DeleteAction(condition.map(pad))
          case PaimonUpdateAction(condition, assignments) =>
            shim.createUpdateAction(condition.map(pad), padValues(assignments))
          case InsertAction(condition, assignments) =>
            shim.createInsertAction(condition.map(pad), padValues(assignments))
          case other => other
        }
        PaimonMergeActionTags.carryFromStar(action, rebuilt)
      }
      shim.createMergeIntoTable(
        merge.targetTable,
        merge.sourceTable,
        pad(merge.mergeCondition),
        merge.matchedActions.map(padAction),
        merge.notMatchedActions.map(padAction),
        resolveNotMatchedBySourceActions(merge).map(padAction),
        withSchemaEvolution = false
      )
    }
  }

  /**
   * The V1 commands analyze the target again, and a relation whose attributes carry a CHAR type
   * gets a `readSidePadding` Project again. Strip the declared types from the relation and from the
   * references to it; the aligned values already carry the length checks.
   */
  private def withCleanedRelation(
      aligned: MergeIntoTable,
      relation: DataSourceV2Relation): MergeIntoTable = {
    val cleaned = SparkShimLoader.shim.copyDataSourceV2Relation(
      relation,
      relation.table,
      relation.output.map(CharVarcharUtils.cleanAttrMetadata))
    val relationAttrs = relation.outputSet
    aligned
      .transformDown { case r: DataSourceV2Relation if r eq relation => cleaned }
      .mapExpressions(_.transform {
        case a: AttributeReference if relationAttrs.contains(a) =>
          CharVarcharUtils.cleanAttrMetadata(a)
      })
      .asInstanceOf[MergeIntoTable]
  }

  private def buildV1Command(v2Table: SparkTable, aligned: MergeIntoTable): LogicalPlan = {
    val notMatchedBySource = resolveNotMatchedBySourceActions(aligned)
    if (v2Table.coreOptions.dataEvolutionEnabled()) {
      MergeIntoPaimonDataEvolutionTable(
        v2Table,
        aligned.targetTable,
        aligned.sourceTable,
        aligned.mergeCondition,
        aligned.matchedActions,
        aligned.notMatchedActions,
        notMatchedBySource
      )
    } else {
      MergeIntoPaimonTable(
        v2Table,
        aligned.targetTable,
        aligned.sourceTable,
        aligned.mergeCondition,
        aligned.matchedActions,
        aligned.notMatchedActions,
        notMatchedBySource
      )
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
