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

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Alias, And, EqualTo, Literal, Not}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Max, Min}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Limit, LocalRelation, LogicalPlan, Project, Union}

/** Finds keys entering or leaving a distinct result, with a signed column after the keys. */
private[spark] object SparkQueryDistinctChanges {

  private val MaxLiteralKeys = 128

  def plan(
      spark: SparkSession,
      before: LogicalPlan,
      after: LogicalPlan,
      survivors: (LogicalPlan, Option[Seq[InternalRow]]) => LogicalPlan): Option[LogicalPlan] =
    fromSummary(spark, summarize(before, after), survivors)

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
      survivors: (LogicalPlan, Option[Seq[InternalRow]]) => LogicalPlan): Option[LogicalPlan] = {
    val keys = summary.output.dropRight(2)
    val minDirection = summary.output(keys.size)
    val maxDirection = summary.output.last
    // A key on both sides survives regardless of a change in its multiplicity.
    val candidates =
      Project(keys :+ minDirection, Filter(EqualTo(minDirection, maxDirection), summary))

    val sample = SparkMaterializedQueryRefresh.compactSample(spark, candidates, MaxLiteralKeys + 1)
    val empty = sample.fold {
      // Wide keys can still use a bounded presence probe before reading unchanged rows.
      val probe = Limit(Literal(1), Project(Seq(Alias(Literal(1), "present")()), candidates))
      SparkMaterializedQueryRefresh.compactSample(spark, probe, 1).exists(_.isEmpty)
    }(_.isEmpty)
    if (empty) return None
    val localRows = sample.filter(_.length <= MaxLiteralKeys).map(_.toSeq)
    val unchanged = survivors(candidates, localRows)
    val (dirty, remaining) = localRows match {
      case Some(captured) =>
        val restricted = SparkMaterializedQueryRefresh
          .localKeyFilter(unchanged.output, captured)
          .map(Filter(_, unchanged))
          .getOrElse(unchanged)
        (LocalRelation(candidates.output, captured), restricted)
      case None => (candidates, unchanged)
    }
    val surviving = Project(remaining.output :+ Alias(Literal(0L), "direction")(), remaining)
    val combined = Union(Seq(dirty, surviving))
    val fields = combined.output.dropRight(1)
    val direction = combined.output.last
    val min = Alias(Min(direction).toAggregateExpression(), "membership_min")()
    val max = Alias(Max(direction).toAggregateExpression(), "membership_max")()
    // A candidate is suppressed by any surviving occurrence of the same complete tuple.
    val sameDirection = EqualTo(min.toAttribute, max.toAttribute)
    val changed = Not(EqualTo(min.toAttribute, Literal(0L)))
    val grouped = Aggregate(fields, fields ++ Seq(min, max), combined)
    Some(Project(fields :+ min.toAttribute, Filter(And(sameDirection, changed), grouped)))
  }
}
