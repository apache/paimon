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

import org.apache.paimon.spark.{PaimonAppendScan, PaimonScan}

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Window}
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.execution.{ExplainUtils, FilterExec, SparkPlan, SparkStrategy, UnaryExecNode}
import org.apache.spark.sql.execution.adaptive.LogicalQueryStage
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation
import org.apache.spark.sql.execution.metric.SQLMetrics
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.types.{DataType, DateType, IntegerType, LongType, NumericType, StringType}

import java.util.{HashMap, PriorityQueue}

/** Filter impossible top ranks before shuffling ordinary append rows. */
class PaimonRankExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit =
    extensions.injectPlannerStrategy(s => new PaimonRankStrategy(s))
}

private[spark] class PaimonRankStrategy(s: SparkSession) extends SparkStrategy {
  private val groupTypes = Set[DataType](StringType, IntegerType, LongType, DateType)

  // Spark 3.5+ may already have inserted a WindowGroupLimit. Do not add a
  // second local filter, including when AQE wraps the native plan in a stage.
  private def eligible(p: LogicalPlan): Boolean =
    p.find(_.nodeName == "WindowGroupLimit").isEmpty && p.collectLeaves().forall {
      case r: DataSourceV2ScanRelation =>
        r.scan match {
          case scan: PaimonScan => PaimonAppendScan.isSimple(scan)
          case _ => false
        }
      case stage: LogicalQueryStage => eligible(stage.logicalPlan)
      case _ => false
    }

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case Filter(cond @ LessThanOrEqual(r: Attribute, IntegerLiteral(k)), w: Window)
        if !plan.isStreaming && !s.sessionState.conf.ansiEnabled && k > 0 && k <= 1024 =>
      (w.windowExpressions, w.partitionSpec, w.orderSpec) match {
        case (
              Seq(alias @ Alias(WindowExpression(_: Rank, _), _)),
              Seq(key: Attribute),
              Seq(order @ SortOrder(value: Attribute, _, _, _)))
            if r.semanticEquals(alias.toAttribute) &&
              groupTypes.contains(key.dataType) && value.dataType.isInstanceOf[NumericType] &&
              eligible(w.child) =>
          val candidates = PaimonRankCandidates(key, order, k, planLater(w.child))
          Seq(FilterExec(cond, WindowExec(Seq(alias), Seq(key), Seq(order), candidates)))
        case _ => Nil
      }
    case _ => Nil
  }
}

/**
 * Drop a row only after k strictly better rows in the same group have already been seen in this
 * partition. Forward ties, and leave the full ranking and filter in place. No local sort or
 * buffering of complete rows is required.
 */
private[spark] case class PaimonRankCandidates(
    key: Attribute,
    order: SortOrder,
    limit: Int,
    child: SparkPlan)
  extends UnaryExecNode {
  override def output: Seq[Attribute] = child.output
  override def outputPartitioning: Partitioning = child.outputPartitioning
  override def outputOrdering: Seq[SortOrder] = child.outputOrdering
  override protected def withNewChildInternal(next: SparkPlan): PaimonRankCandidates =
    copy(child = next)

  // Spark 3.2 with Scala 2.13 calls a trait bridge that later Spark versions no
  // longer emit. Use the stable plan fields directly for EXPLAIN FORMATTED.
  override def verboseStringWithOperatorId(): String = {
    s"""
       |$formattedNodeName
       |${ExplainUtils.generateFieldString("Input", child.output)}
       |Arguments: ${argString(conf.maxToStringFields)}
       |""".stripMargin
  }

  override lazy val metrics = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"))

  override protected def doExecute(): RDD[InternalRow] = {
    val attrs = child.output
    val groupKey = key
    val sort = order
    val k = limit
    val outputRows = longMetric("numOutputRows")
    child.execute().mapPartitions {
      rows =>
        val projectGroup = UnsafeProjection.create(Seq(groupKey), attrs)
        val projectOrder = UnsafeProjection.create(Seq(sort.child), attrs)
        val bound = BoundReference(0, sort.child.dataType, sort.child.nullable)
        val cmp =
          RowOrdering.create(Seq(SortOrder(bound, sort.direction, sort.nullOrdering, Nil)), Nil)
        val reverse = cmp.reverse
        val groups = new HashMap[UnsafeRow, PriorityQueue[InternalRow]]()
        val capacity = math.min(1024, 16384 / k)
        var enabled = true
        def keep(row: InternalRow): Boolean = {
          val group = projectGroup(row)
          var heap = groups.get(group)
          if (heap == null) {
            // Bound per-task memory even on long strings or high-cardinality keys.
            if (groups.size() >= capacity || group.getSizeInBytes > 1024) {
              enabled = false
              groups.clear()
              return true
            }
            heap = new PriorityQueue[InternalRow](k, reverse)
            groups.put(group.copy(), heap)
          }
          val value = projectOrder(row)
          if (heap.size() == k) {
            val comparison = cmp.compare(value, heap.peek())
            if (comparison > 0) return false
            if (comparison == 0) return true
            heap.poll()
          }
          heap.add(value.copy())
          true
        }
        rows.filter {
          row =>
            val pass = !enabled || keep(row)
            if (pass) outputRows += 1
            pass
        }
    }
  }
}
