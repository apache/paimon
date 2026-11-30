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

package org.apache.paimon.spark.procedure

import org.apache.spark.sql.{PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Alias, And, EqualNullSafe, EqualTo, Expression, Literal}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Max, Min}
import org.apache.spark.sql.catalyst.plans.LeftAnti
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, JoinHint, LocalRelation, LogicalPlan, Project, Union}

/** Finds keys entering or leaving a distinct result, with a signed column after the keys. */
private[procedure] object SparkMaterializedDistinctChanges {

  private val MaxLiteralKeys = 128

  def plan(
      spark: SparkSession,
      before: LogicalPlan,
      after: LogicalPlan,
      unchanged: LogicalPlan,
      matchNulls: Boolean = true): Option[LogicalPlan] =
    fromSummary(spark, summarize(before, after), unchanged, matchNulls)

  def summarize(before: LogicalPlan, after: LogicalPlan): LogicalPlan = {
    def signed(input: LogicalPlan, direction: Long): LogicalPlan =
      Project(input.output :+ Alias(Literal(direction), "direction")(), input)

    val changes = Union(Seq(signed(before, -1L), signed(after, 1L)))
    val keys = changes.output.dropRight(1)
    val direction = changes.output.last
    val minDirection = Alias(Min(direction).toAggregateExpression(), "min_direction")()
    val maxDirection = Alias(Max(direction).toAggregateExpression(), "max_direction")()
    Aggregate(keys, keys ++ Seq(minDirection, maxDirection), changes)
  }

  def fromSummary(
      spark: SparkSession,
      summary: LogicalPlan,
      unchanged: LogicalPlan,
      matchNulls: Boolean = true): Option[LogicalPlan] = {
    val keys = summary.output.dropRight(2)
    val minDirection = summary.output(keys.size)
    val maxDirection = summary.output.last
    // A key on both sides survives regardless of a change in its multiplicity.
    val candidates =
      Project(keys :+ minDirection, Filter(EqualTo(minDirection, maxDirection), summary))

    val sample = PaimonUtils
      .createDataset(spark, candidates)
      .queryExecution
      .executedPlan
      .executeTake(MaxLiteralKeys + 1)
      .toSeq
    if (sample.isEmpty) {
      return None
    }
    val (dirty, probeInput) = if (sample.size <= MaxLiteralKeys) {
      val restricted = SparkMaterializedQueryRefresh
        .localKeyFilter(unchanged.output, sample)
        .map(Filter(_, unchanged))
        .getOrElse(unchanged)
      (LocalRelation(candidates.output, sample), restricted)
    } else {
      (candidates, unchanged)
    }

    // The snapshots can contain the same resolved relation with identical attribute IDs.
    val probe = Project(probeInput.output.map(attr => Alias(attr, attr.name)()), probeInput)
    val matchKey = dirty.output
      .dropRight(1)
      .zip(probe.output)
      .map { case (a, b) => if (matchNulls) EqualNullSafe(a, b) else EqualTo(a, b) }
      .reduceLeftOption[Expression](And)
    Some(Join(dirty, probe, LeftAnti, matchKey, JoinHint.NONE))
  }
}
