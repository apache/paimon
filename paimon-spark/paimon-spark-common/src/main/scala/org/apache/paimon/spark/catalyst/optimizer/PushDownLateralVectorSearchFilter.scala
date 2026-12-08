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

package org.apache.paimon.spark.catalyst.optimizer

import org.apache.paimon.spark.catalyst.plans.logical.{LateralVectorSearch, PaimonTableValuedFunctions}

import org.apache.spark.sql.catalyst.expressions.{And, AttributeSet, PredicateHelper}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, GlobalLimit, LocalLimit, LogicalPlan, Project, Sort}
import org.apache.spark.sql.catalyst.rules.Rule

/** Pushes filters on the query side below lateral vector search. */
object PushDownLateralVectorSearchFilter extends Rule[LogicalPlan] with PredicateHelper {

  override def apply(plan: LogicalPlan): LogicalPlan = plan.transform {
    case filter @ Filter(condition, lvs: LateralVectorSearch) =>
      val predicates = splitConjunctivePredicates(condition)
      val (pushDownToLeft, otherPredicates) = predicates.partition {
        predicate => predicate.deterministic && predicate.references.subsetOf(lvs.child.outputSet)
      }
      val (pushDownToSearch, stayUp) = otherPredicates
        .map {
          predicate =>
            val converted =
              if (
                predicate.deterministic &&
                predicate.references.nonEmpty &&
                predicate.references.subsetOf(lvs.searchFilterOutputSet)
              ) {
                PaimonTableValuedFunctions.convertLateralVectorSearchFilters(
                  lvs.innerTable,
                  lvs.vectorSearchOutput,
                  lvs.projectList,
                  lvs.projectOutput,
                  Seq(predicate))
              } else {
                None
              }
            predicate -> converted
        }
        .partition(_._2.isDefined)

      if (pushDownToLeft.isEmpty && pushDownToSearch.isEmpty) {
        filter
      } else {
        val lvsWithPushedLeft = if (pushDownToLeft.isEmpty) {
          lvs
        } else {
          lvs.copy(left = Filter(buildBalancedPredicate(pushDownToLeft, And), lvs.child))
        }
        val newLateralVectorSearch = if (pushDownToSearch.isEmpty) {
          lvsWithPushedLeft
        } else if (lvs.distanceRange.isDefined) {
          lvsWithPushedLeft.copy(
            rangePredicates = lvs.rangePredicates ++ pushDownToSearch.flatMap(_._2.getOrElse(Nil)))
        } else {
          lvsWithPushedLeft.copy(searchFilters = lvs.searchFilters ++ pushDownToSearch.map(_._1))
        }
        if (stayUp.isEmpty) {
          newLateralVectorSearch
        } else {
          Filter(buildBalancedPredicate(stayUp.map(_._1), And), newLateralVectorSearch)
        }
      }
  }
}

/** Keeps only the range-search columns required by the consumer and its predicates. */
object PruneVectorRangeSearchColumns extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformUp {
    case project: Project =>
      project.copy(child = prune(project.child, project.references))
    case aggregate: Aggregate =>
      aggregate.copy(child = prune(aggregate.child, aggregate.references))
  }

  private def prune(plan: LogicalPlan, required: AttributeSet): LogicalPlan = plan match {
    case filter: Filter =>
      filter.copy(child = prune(filter.child, required ++ filter.condition.references))
    case sort: Sort =>
      sort.copy(child = prune(sort.child, required ++ sort.references))
    case limit: LocalLimit =>
      limit.copy(child = prune(limit.child, required))
    case limit: GlobalLimit =>
      limit.copy(child = prune(limit.child, required))
    case search: LateralVectorSearch if search.distanceRange.isDefined =>
      val (projects, outputs) = search.projectList
        .zip(search.projectOutput)
        .filter { case (_, output) => required.contains(output) }
        .unzip
      if (outputs.size == search.projectOutput.size) {
        search
      } else {
        val inputs = AttributeSet.fromAttributeSets(projects.map(_.references))
        search.copy(
          projectList = projects,
          projectOutput = outputs,
          vectorSearchOutput = search.vectorSearchOutput.filter(inputs.contains))
      }
    case other => other
  }
}
