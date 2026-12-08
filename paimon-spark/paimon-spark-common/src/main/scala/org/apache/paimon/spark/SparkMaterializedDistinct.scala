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

package org.apache.paimon.spark

import org.apache.paimon.data.BinaryRow
import org.apache.paimon.predicate.Predicate
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.materialized.DataEvolutionMaterializedDistinctRefresh.DistinctQuery
import org.apache.paimon.table.sink.CommitMessage
import org.apache.paimon.types.RowType
import org.apache.paimon.utils.Range

import org.apache.spark.sql.{PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.plans.logical.Distinct
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{StringType, StructType, TimestampNTZType, TimestampType}

import java.util.{List => JList, Map => JMap, Optional}
import java.util.function.Supplier

/** Applies membership changes of a distinct projection. */
final private[spark] class SparkMaterializedDistinct(
    spark: SparkSession,
    plan: Distinct,
    keys: Seq[Expression],
    relation: DataSourceV2Relation,
    scanPredicate: Option[Predicate],
    output: StructType)
  extends DistinctQuery {

  private val execution = new SparkMaterializedQuery(spark, output)
  private val membership =
    new SparkMaterializedDistinctChanges(spark, execution, relation, scanPredicate)

  override def write(target: FileStoreTable, input: FileStoreTable): JList[CommitMessage] = {
    val pinned = execution.pin(plan, relation, input, scanPredicate.toSeq)
    execution.write(target, PaimonUtils.createDataset(spark, pinned))
  }

  override def delta(
      outputType: RowType,
      before: FileStoreTable,
      after: FileStoreTable,
      changes: JList[Range],
      unchanged: Supplier[JList[Range]]): Optional[JMap[BinaryRow, java.lang.Long]] = {
    // The target applies deltas by exact row bytes. Use a complete result for types
    // whose Spark equivalence classes can have multiple physical representations.
    if (
      !keys.forall {
        key =>
          SparkMaterializedView.supportsFileComparison(key.dataType) ||
          key.dataType == StringType || key.dataType == TimestampType ||
          key.dataType == TimestampNTZType
      }
    ) {
      return Optional.empty()
    }
    val signed = membership.delta(plan.child, keys, before, after, changes, unchanged.get())
    execution.signedDelta(outputType, PaimonUtils.createDataset(spark, signed))
  }
}
