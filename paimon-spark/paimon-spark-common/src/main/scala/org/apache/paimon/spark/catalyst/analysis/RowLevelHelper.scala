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
import org.apache.paimon.spark.catalyst.optimizer.OptimizeMetadataOnlyDeleteFromPaimonTable
import org.apache.paimon.spark.commands.StoredKeyBucket
import org.apache.paimon.spark.schema.PaimonMetadataColumn.charKeyBucketColumn
import org.apache.paimon.table.{BucketMode, FileStoreTable, Table}

import org.apache.spark.sql.catalyst.{FunctionIdentifier, SQLConfHelper}
import org.apache.spark.sql.catalyst.analysis.{EliminateSubqueryAliases, FunctionRegistry}
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeReference, AttributeSet, BinaryExpression, Cast, EqualTo, Expression, ExprId, If, IsNotNull, Literal, OuterReference, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{Assignment, LogicalPlan, MergeIntoTable, Project, UpdateTable}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.paimon.shims.SparkShimLoader

import scala.collection.JavaConverters._

trait RowLevelHelper extends SQLConfHelper {

  val operation: RowLevelOp

  protected def checkPaimonTable(table: Table): Unit = {
    operation.checkValidity(table)
  }

  protected def checkSubquery(condition: Expression): Unit = {
    if (SubqueryExpression.hasSubquery(condition)) {
      throw new RuntimeException(
        s"Subqueries are not supported in $condition operation (condition = $condition).")
    }
  }

  protected def validUpdateAssignment(
      output: AttributeSet,
      primaryKeys: Seq[String],
      assignments: Seq[Assignment]): Boolean = {
    !primaryKeys.exists {
      primaryKey => isUpdateExpressionToPrimaryKey(output, assignments, primaryKey)
    }
  }

  // Check whether there is an update expression related to primary key.
  protected def isUpdateExpressionToPrimaryKey(
      output: AttributeSet,
      expressions: Seq[Expression],
      primaryKey: String): Boolean = {
    val resolver = conf.resolver

    // Check whether this attribute is same to primary key and is from target table.
    def isTargetPrimaryKey(attr: AttributeReference): Boolean = {
      resolver(primaryKey, attr.name) && output.contains(attr)
    }

    expressions
      .filterNot {
        case BinaryExpression(left, right) => left == right
        case Assignment(key, value) => key == value
        case _ => false
      }
      .exists {
        case EqualTo(left: AttributeReference, right: AttributeReference) =>
          isTargetPrimaryKey(left) || isTargetPrimaryKey(right)
        case Assignment(key: AttributeReference, _) =>
          isTargetPrimaryKey(key)
        case _ => false
      }
  }

  protected def shouldFallbackToV1(table: SparkTable): Boolean = {
    !SparkTable.supportsV2RowLevelOps(table)
  }

  // `SparkTable.supportsV2RowLevelOps` controls whether the table exposes Spark row-level
  // capability at all. These per-operation checks are the remaining V1 fallbacks for cases Spark's
  // V2 rewrite cannot safely handle: metadata-only DELETE, non-rewritable UPDATE/MERGE, or
  // assignments that have not been aligned yet.
  /** Determines if DataSourceV2 delete is not supported for the given table. */
  protected def shouldFallbackToV1Delete(table: SparkTable, condition: Expression): Boolean = {
    shouldFallbackToV1(table) ||
    OptimizeMetadataOnlyDeleteFromPaimonTable.isMetadataOnlyDelete(
      table.getTable.asInstanceOf[FileStoreTable],
      condition)
  }

  /** Determines if DataSourceV2 update is not supported for the given table. */
  protected def shouldFallbackToV1Update(table: SparkTable, updateTable: UpdateTable): Boolean = {
    shouldFallbackToV1(table) ||
    !updateTable.rewritable ||
    !updateTable.aligned
  }

  /** Determines if DataSourceV2 merge into is not supported for the given table. */
  protected def shouldFallbackToV1MergeInto(m: MergeIntoTable): Boolean = {
    val relation = PaimonRelation.getPaimonRelation(m.targetTable)
    val table = relation.table.asInstanceOf[SparkTable]
    shouldFallbackToV1(table) ||
    !m.rewritable ||
    !m.aligned
  }

  /**
   * Rewrites references to the attributes of `from` into the positionally matching attributes of
   * `to`. Both come from the same table, so they line up 1:1; attributes that already share an
   * exprId (every non-CHAR column) are left alone.
   */
  protected def relationAttributeRewriter(
      from: Seq[Attribute],
      to: Seq[Attribute]): Expression => Expression = {
    require(
      from.size == to.size,
      s"Table output ${from.mkString(", ")} does not line up with relation output " +
        s"${to.mkString(", ")}.")
    val mapping: Map[ExprId, Attribute] = from
      .zip(to)
      .collect { case (f, t) if f.exprId != t.exprId => f.exprId -> t }
      .toMap
    ExpressionHelper.rewriteAttributes(mapping)
  }

  /**
   * The analyzer reads a CHAR column of `target` through a `readSidePadding` Project over
   * `relation`, but a V1 command plans on `relation` and reads the stored value. Maps both the
   * Project's attribute and the relation's attribute of each such column to its padded value.
   * Partition columns are padded too, as the stored partition value may lack the padding; a padded
   * condition does not convert to a Paimon predicate, so it does not prune partitions.
   */
  protected def readSidePaddedColumns(
      target: LogicalPlan,
      relation: DataSourceV2Relation): Map[ExprId, Expression] =
    EliminateSubqueryAliases(target) match {
      case Project(projectList, child) if child eq relation =>
        projectList
          .zip(relation.output)
          .zip(target.output)
          .flatMap {
            case ((alias: Alias, attr), qualified) =>
              val padded = alias.child.transform {
                case a: AttributeReference if a.exprId == attr.exprId =>
                  a.withQualifier(qualified.qualifier)
              }
              Seq(alias.exprId -> padded, attr.exprId -> padded)
            case _ => Nil
          }
          .toMap
      case _ => Map.empty
    }

  /**
   * Replaces each reference to a key of `padded` with its padded value, outer references in
   * subqueries included. Apply it to what a statement reads: not to assignment keys, and before
   * alignment adds the unassigned columns, which keep their stored values.
   */
  protected def padReads(padded: Map[ExprId, Expression])(expression: Expression): Expression = {
    def padOuterReferences(plan: LogicalPlan): LogicalPlan = plan.transform {
      case p =>
        p.transformExpressionsUp {
          case OuterReference(attr) if padded.contains(attr.exprId) =>
            padded(attr.exprId).transform { case a: AttributeReference => OuterReference(a) }
        }
    }

    def pad(e: Expression): Expression = e match {
      case attr: AttributeReference => padded.getOrElse(attr.exprId, attr)
      case subquery: SubqueryExpression => subquery.withNewPlan(padOuterReferences(subquery.plan))
      case other => other.mapChildren(pad)
    }

    if (padded.isEmpty) expression else pad(expression)
  }

  protected def parquetKeyCheck(
      relation: DataSourceV2Relation,
      table: FileStoreTable): (DataSourceV2Relation, Expression) = {
    val name = charKeyBucketColumn(table).name
    val (scan, bucket) = relation.output.find(_.name == name) match {
      case Some(existing) => (relation, existing)
      case None =>
        val attr = relation.metadataOutput.find(_.name == name).get
        val withBucket = SparkShimLoader.shim.copyDataSourceV2Relation(
          relation,
          relation.table,
          relation.output :+ attr)
        (withBucket, attr)
    }
    val check = if (table.bucketMode() == BucketMode.HASH_FIXED) {
      // Compaction can preserve a file's original bucket while rewriting a historical ORC
      // key with its trailing spaces already removed by the reader.
      val keys = table
        .schema()
        .bucketKeys()
        .asScala
        .map(name => relation.output.find(_.name == name).get)
        .toSeq
      EqualTo(
        bucket,
        StoredKeyBucket(keys, table.schema().logicalBucketKeyType(), table.coreOptions()))
    } else {
      IsNotNull(bucket)
    }
    (scan, check)
  }

  protected def requireParquetCharKey(check: Expression, value: Expression): Expression = {
    val error = FunctionRegistry.builtin.lookupFunction(
      FunctionIdentifier("raise_error"),
      Seq(Literal(
        "Cannot preserve the stored CHAR primary key: unsupported file format or mismatched bucket.")))
    If(check, value, Cast(error, value.dataType))
  }
}
