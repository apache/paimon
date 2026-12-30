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

import org.apache.paimon.schema.TableSchema
import org.apache.paimon.spark.SparkTable
import org.apache.paimon.spark.catalyst.Compatibility
import org.apache.paimon.spark.catalyst.analysis.RowLevelHelper.{charKeyWriteback, requireCharKey}
import org.apache.paimon.spark.catalyst.analysis.expressions.ExpressionHelper
import org.apache.paimon.spark.commands.{MergeIntoPaimonDataEvolutionTable, MergeIntoPaimonTable}
import org.apache.paimon.spark.schema.PaimonMetadataColumn.charPrimaryKeysForWriteback
import org.apache.paimon.table.{FileStoreTable, Table}
import org.apache.paimon.table.PrimaryKeyTableUtils.validatePKUpsertDeletable

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{AssertTrue, Attribute, AttributeReference, AttributeSet, EqualNullSafe, Expression, ExprId, If, Literal, StringTrimRight, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, MetadataColumnHelper}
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
        case input: MergeIntoTable
            if input.resolved && PaimonRelation.isPaimonTable(input.targetTable) &&
              !PaimonMergeActionTags.isAligned(input) =>
          val inputRelation = PaimonRelation.getPaimonRelation(input.targetTable)
          var v2Table = inputRelation.table.asInstanceOf[SparkTable]
          val unwrapped = unwrapReadSidePadding(input, inputRelation)
          val (merge, relation, rebind) =
            unwrapped.getOrElse((input, inputRelation, identity[Expression] _))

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

          // Reads use the original CHAR semantics, including comparisons already padded by Spark.
          val reads = if (unwrapped.isDefined) {
            padMergeReads(
              merge,
              readSidePaddedColumns(input.targetTable, inputRelation),
              v2Table.getTable.partitionKeys().asScala.toSet,
              rebind)
          } else {
            merge
          }
          // Alignment uses the evolved schema. The merge command commits it during execution.
          val baseSchema = v2Table.getTable match {
            case fileStore: FileStoreTable if charPrimaryKeysForWriteback(fileStore).nonEmpty =>
              Some(fileStore.schema())
            case _ => None
          }
          val (resolvedMerge, targetRelation, expectedBaseSchema) =
            evolveTargetIfNeeded(reads, relation, v2Table, spark, resolveNotMatchedBySourceActions)
              .map { case (m, r, t) => v2Table = t; (m, r, baseSchema) }
              .getOrElse((reads, relation, None))

          val targetOutput = v2Table.getTable match {
            case table: FileStoreTable if charPrimaryKeysForWriteback(table).nonEmpty =>
              targetRelation.output.filterNot(_.isMetadataCol)
            case _ => targetRelation.output
          }
          val aligned = alignAllMergeActions(resolvedMerge, targetOutput)

          if (!shouldFallbackToV1MergeInto(aligned)) {
            // Tag so the analyzer's idempotence re-run skips this node (V1 fallback is a different
            // node type and doesn't need the tag).
            PaimonMergeActionTags.markAligned(aligned)
          } else {
            buildV1Command(
              v2Table,
              withCleanedRelation(aligned, targetRelation),
              expectedBaseSchema)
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
  private def unwrapReadSidePadding(merge: MergeIntoTable, relation: DataSourceV2Relation)
      : Option[(MergeIntoTable, DataSourceV2Relation, Expression => Expression)] = {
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
      Some((unwrapped.mapExpressions(rebind).asInstanceOf[MergeIntoTable], restored, rebind))
    }
  }

  /** Pads the conditions and assigned values of `merge`; assignment keys are left as they are. */
  private def padMergeReads(
      merge: MergeIntoTable,
      padded: Map[ExprId, Expression],
      partitions: Set[String],
      rebind: Expression => Expression): MergeIntoTable = {
    if (padded.isEmpty) {
      merge
    } else {
      val shim = SparkShimLoader.shim
      val pad = padReads(padded) _
      // TODO(#12101): write back the stored value of a CHAR partition column outside
      // the primary key when it is assigned to itself.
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
      // Rebind after padScanCondition so expressions expanded from Spark 4 BETWEEN.parameters
      // (which are outside children during unwrapReadSidePadding) bind to the relation attributes.
      shim.createMergeIntoTable(
        merge.targetTable,
        merge.sourceTable,
        rebind(padScanCondition(merge.mergeCondition, padded, partitions)),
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
    if (!relation.output.exists(a => CharVarcharUtils.getRawType(a.metadata).isDefined)) {
      return aligned
    }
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

  private def buildV1Command(
      v2Table: SparkTable,
      aligned: MergeIntoTable,
      expectedBaseSchema: Option[TableSchema]): LogicalPlan = {
    val notMatchedBySource = resolveNotMatchedBySourceActions(aligned)
    if (v2Table.coreOptions.dataEvolutionEnabled()) {
      val partitionKeys = v2Table.getTable.partitionKeys().asScala.toSeq
      MergeIntoPaimonDataEvolutionTable(
        v2Table,
        aligned.targetTable,
        aligned.sourceTable,
        aligned.mergeCondition,
        validatePartitionAssignments(aligned.matchedActions, partitionKeys),
        aligned.notMatchedActions,
        notMatchedBySource
      )
    } else {
      val (target, rewriteUpdate, targetValues) = preserveCharKeys(aligned, v2Table)
      MergeIntoPaimonTable(
        v2Table,
        target,
        aligned.sourceTable,
        aligned.mergeCondition,
        aligned.matchedActions.map(rewriteUpdate),
        aligned.notMatchedActions,
        notMatchedBySource.map(rewriteUpdate),
        targetValues,
        expectedBaseSchema
      )
    }
  }

  private def preserveCharKeys(
      merge: MergeIntoTable,
      table: SparkTable): (LogicalPlan, MergeAction => MergeAction, Seq[Expression]) = {
    val storeTable = table.getTable.asInstanceOf[FileStoreTable]
    val charKeys = charPrimaryKeysForWriteback(storeTable)
    if (charKeys.isEmpty) {
      return (merge.targetTable, identity, Nil)
    }

    val primaryKeys = storeTable.primaryKeys().asScala.toSet
    val relation = PaimonRelation.getPaimonRelation(merge.targetTable)
    val dataKeys = charKeys -- storeTable.partitionKeys().asScala
    val (scan, writeKey) =
      if (dataKeys.nonEmpty) charKeyWriteback(relation, storeTable)
      else (relation, (_: Attribute, value: Expression) => value)
    def guard(key: Attribute, value: Expression): Expression = {
      if (dataKeys.contains(key.name)) writeKey(key, value)
      else value
    }
    val target = merge.targetTable.transform {
      case r: DataSourceV2Relation if r eq relation => scan
    }

    def rewriteUpdate(action: MergeAction): MergeAction = action match {
      case PaimonUpdateAction(condition, assignments) =>
        val updated = assignments.map {
          case assignment @ Assignment(key: Attribute, value) if charKeys.contains(key.name) =>
            val output = if (!key.semanticEquals(value)) {
              val sameKey = if (conf.charVarcharAsString) {
                EqualNullSafe(value, key)
              } else {
                EqualNullSafe(StringTrimRight(value), StringTrimRight(key))
              }
              requireCharKey(sameKey, key, "Can't update the CHAR primary key column in MERGE.")
            } else {
              value
            }
            assignment.copy(value = guard(key, output))
          case assignment @ Assignment(key: Attribute, value) if primaryKeys.contains(key.name) =>
            val output = if (!key.semanticEquals(value)) {
              val sameKey = EqualNullSafe(value, key)
              requireCharKey(sameKey, key, "Can't update the primary key column in update clause.")
            } else {
              value
            }
            assignment.copy(value = output)
          case assignment => assignment
        }
        SparkShimLoader.shim.createUpdateAction(condition, updated)
      case other => other
    }

    val targetValues = merge.targetTable.output
      .filterNot(_.isMetadataCol)
      .map(attr => guard(attr, attr))
    (target, rewriteUpdate, targetValues)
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
