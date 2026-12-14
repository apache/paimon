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

import org.apache.paimon.CoreOptions
import org.apache.paimon.spark.SparkTable
import org.apache.paimon.spark.catalyst.optimizer.OptimizeMetadataOnlyDeleteFromPaimonTable
import org.apache.paimon.table.{FallbackReadFileStoreTable, FileStoreTable, Table}

import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, AttributeSet, BinaryExpression, EqualTo, Expression, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{Assignment, MergeIntoTable, UpdateTable}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.paimon.shims.SparkShimLoader

import java.util.Collections

trait RowLevelHelper extends SQLConfHelper {

  val operation: RowLevelOp

  protected def checkPaimonTable(table: Table): Unit = {
    operation.checkValidity(table)
  }

  /**
   * Row-level writes must read exactly the partitions they write to. A
   * [[FallbackReadFileStoreTable]] may widen a missing partition to an older one
   * (`chain-table.fallback-last-enabled`), so the widening is disabled for the mutation scan while
   * the exact branch fallback of `scan.fallback-branch` is preserved.
   */
  protected def rowLevelWriteTable(table: FileStoreTable): FileStoreTable = table match {
    case fallback: FallbackReadFileStoreTable =>
      fallback.copy(
        Collections.singletonMap(CoreOptions.CHAIN_TABLE_FALLBACK_LAST_ENABLED.key(), "false"))
    case other => other
  }

  /** Rewires `relation` to [[rowLevelWriteTable]] so plan reads are not widened. */
  protected def rowLevelWriteRelation(
      relation: DataSourceV2Relation,
      writeTable: FileStoreTable): DataSourceV2Relation = {
    relation.table match {
      case sparkTable: SparkTable if sparkTable.getTable eq writeTable => relation
      case _ =>
        SparkShimLoader.shim.copyDataSourceV2Relation(
          relation,
          SparkTable.of(writeTable),
          relation.output)
    }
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
}
