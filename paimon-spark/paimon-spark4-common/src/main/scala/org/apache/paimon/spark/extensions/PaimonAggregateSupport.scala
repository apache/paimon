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

package org.apache.paimon.spark.extensions

import org.apache.spark.sql.catalyst.expressions.{And, Between, CommonExpressionRef, Expression, With}
import org.apache.spark.sql.catalyst.plans.logical.Aggregate

private[spark] object PaimonAggregateSupport {

  // At post-hoc resolution Spark 4 keeps BETWEEN and can bind its input once
  // with With. Use the resolved replacement, including any implicit casts.
  // Both callers still validate the expanded predicate before rewriting it.
  def normalizeRanges(e: Expression): Expression = e.transformUp {
    case b: Between =>
      b.replacement match {
        case w: With if w.defs.size == 1 && w.defs.head.child.deterministic =>
          val bound = w.defs.head
          w.child.transformUp {
            case ref: CommonExpressionRef if ref.id == bound.id => bound.child
          }
        case a: And => a
        case _ => b
      }
  }

  def hasHint(a: Aggregate): Boolean = a.hint.isDefined
}
