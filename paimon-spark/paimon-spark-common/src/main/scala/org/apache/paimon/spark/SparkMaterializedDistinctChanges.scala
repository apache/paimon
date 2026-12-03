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

import org.apache.paimon.predicate.Predicate
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.utils.Range

import org.apache.spark.sql.{PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Attribute, AttributeReference, EqualNullSafe, EqualTo, Expression, In, IsNull, Literal, Or}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Max, Min}
import org.apache.spark.sql.catalyst.plans.LeftAnti
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, HintInfo, Join, JoinHint, Limit, LocalRelation, LogicalPlan, Project, SHUFFLE_MERGE, Union}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation

import java.util.{List => JList}

/** Computes which distinct keys enter or leave the result between pinned snapshots. */
final private[spark] class SparkMaterializedDistinctChanges(
    spark: SparkSession,
    execution: SparkMaterializedQuery,
    relation: DataSourceV2Relation,
    scanPredicate: Option[Predicate]) {

  def delta(
      projection: LogicalPlan,
      keyExpressions: Seq[Expression],
      before: FileStoreTable,
      after: FileStoreTable,
      changes: JList[Range],
      unchanged: JList[Range],
      filters: Seq[Expression] = Nil,
      nullableKeys: Boolean = true): LogicalPlan = {
    def read(input: FileStoreTable, ranges: JList[Range], extra: Seq[Expression]): LogicalPlan = {
      val pushed =
        Option(input).flatMap(SparkMaterializedView.sourcePredicate(filters ++ extra, relation, _))
      execution.pin(projection, relation, input, scanPredicate.toSeq ++ pushed, Some(ranges))
    }

    val candidates = summarize(read(before, changes, Nil), read(after, changes, Nil))
    if (unchanged.isEmpty) {
      return candidates
    }

    val columns = keyExpressions.zipWithIndex.collect {
      case (attribute: AttributeReference, index)
          if relation.outputSet.contains(attribute) &&
            SparkMaterializedView.supportsFileComparison(attribute.dataType) =>
        (attribute, index)
    }
    val sampleLimit = maxSampleKeys(candidates, columns.nonEmpty)
    val sample = if (sampleLimit > 0) {
      // A single output partition bounds how many serialized keys can reach the driver.
      val rows = PaimonUtils
        .createDataset(spark, candidates)
        .coalesce(1)
        .queryExecution
        .executedPlan
        .executeTake(sampleLimit + 1)
        .toSeq
      if (rows.isEmpty) {
        return LocalRelation(candidates.output)
      }
      Option(rows).filter(_.size <= sampleLimit)
    } else {
      None
    }

    val dirty = sample.map(LocalRelation(candidates.output, _)).getOrElse(candidates)
    val extra = sample.toSeq.flatMap {
      rows => columns.map { case (column, index) => matchSample(column, index, rows) }
    }
    val remaining = read(after, unchanged, extra)
    // File bounds may overlap many irrelevant rows. Filter projected keys before shuffling.
    val eligible = sample
      .map {
        rows =>
          val predicates = remaining.output.zipWithIndex.map {
            case (column, index) => matchSample(column, index, rows)
          }
          Filter(predicates.reduceLeft[Expression](And), remaining)
      }
      .getOrElse(remaining)
    // After folding a constant key, Spark can choose a nested-loop join. One match suffices.
    val probeInput =
      if (keyExpressions.forall(_.foldable)) Limit(Literal(1), eligible) else eligible
    // Both pinned inputs originate from the same analyzed relation.
    val probe = Project(probeInput.output.map(attr => Alias(attr, attr.name)()), probeInput)
    val equalKeys = dirty.output
      .dropRight(1)
      .zip(probe.output)
      .map {
        case (left, right) =>
          if (nullableKeys) EqualNullSafe(left, right) else EqualTo(left, right)
      }
      .reduceLeft[Expression](And)
    // A small candidate set does not bound the surviving rows or their serialized keys.
    val shuffle = JoinHint(None, Some(HintInfo(Some(SHUFFLE_MERGE))))
    Join(dirty, probe, LeftAnti, Some(equalKeys), shuffle)
  }

  private def summarize(before: LogicalPlan, after: LogicalPlan): LogicalPlan = {
    def signed(input: LogicalPlan, direction: Long): LogicalPlan =
      Project(input.output :+ Alias(Literal(direction), "direction")(), input)

    val changes = Union(Seq(signed(before, -1L), signed(after, 1L)))
    val keys = changes.output.dropRight(1)
    val direction = changes.output.last
    val minimum = Alias(Min(direction).toAggregateExpression(), "min_direction")()
    val maximum = Alias(Max(direction).toAggregateExpression(), "max_direction")()
    val summary = Aggregate(keys, keys ++ Seq(minimum, maximum), changes)
    // A key contributes a delta only if it appears on exactly one side of the change.
    Project(
      keys :+ minimum.toAttribute,
      Filter(EqualTo(minimum.toAttribute, maximum.toAttribute), summary))
  }

  private def maxSampleKeys(candidates: LogicalPlan, canPrune: Boolean): Int = {
    val keys = candidates.output.dropRight(1)
    if (
      !canPrune || !keys.forall(key => SparkMaterializedView.supportsFileComparison(key.dataType))
    ) {
      return 0
    }
    val driverLimit = spark.sparkContext.getConf.getSizeAsBytes("spark.driver.maxResultSize", "0")
    if (driverLimit == 0L) {
      128
    } else {
      val keyBytes = 64L + 24L * keys.size
      math.max(0L, math.min(128L, (driverLimit / 2 - 4096L) / keyBytes - 1L)).toInt
    }
  }

  private def matchSample(column: Attribute, index: Int, sample: Seq[InternalRow]): Expression = {
    val (nulls, values) = sample.partition(_.isNullAt(index))
    val membership = In(
      column,
      values.map(row => Literal.create(row.get(index, column.dataType), column.dataType)).distinct)
    if (values.isEmpty) {
      IsNull(column)
    } else if (nulls.isEmpty) {
      membership
    } else {
      Or(IsNull(column), membership)
    }
  }
}
