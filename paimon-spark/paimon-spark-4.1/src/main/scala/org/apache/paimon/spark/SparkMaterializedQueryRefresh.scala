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

import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.materialized.DataEvolutionMaterializedQueryRefresh
import org.apache.paimon.table.materialized.DataEvolutionMaterializedQueryRefresh.{Input, Source, Target}
import org.apache.paimon.utils.Range

import org.apache.spark.sql.{PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{And, Attribute, AttributeSet, EqualTo, Expression, GreaterThanOrEqual, LessThanOrEqual, Literal, MetadataAttribute, Or}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LocalRelation, LogicalPlan, Project, Union}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation

import scala.collection.JavaConverters._
import scala.collection.mutable

/** Builds snapshot-pinned Spark plans for compound projections. */
private[spark] object SparkMaterializedQueryRefresh {

  private val RowId = "_ROW_ID"
  private val MaxRowRangeDisjunctions = 128

  def bind(spark: SparkSession, query: LogicalPlan): FileStoreTable => Unit = {
    require(
      query.exists(_.isInstanceOf[Union]) && !query.exists {
        case _: Project | _: Filter | _: Union | _: DataSourceV2Relation => false
        case _ => true
      },
      "Query refresh requires UNION ALL over Data Evolution tables."
    )
    val relations = query.collect { case relation: DataSourceV2Relation => relation }.distinct
    require(relations.nonEmpty, "Query refresh requires a Data Evolution source.")
    val tables = relations.map {
      relation =>
        val table = relation.table match {
          case SparkTable(table: FileStoreTable) => table
          case _ => throw new IllegalArgumentException("Expected a Data Evolution source.")
        }
        relation -> table
    }.toMap
    val references = AttributeSet(sourceAttributes(query, query.outputSet))
    val declared = AttributeSet(query.flatMap(_.references.toSeq))
    val referencedColumns = relations.map {
      relation =>
        val source = tables(relation)
        val columns = relation.output.filter(references.contains).map(_.name)
        val metadata = (relation.output ++ relation.metadataOutput)
          .filter(attribute => MetadataAttribute.isValid(attribute.metadata))
        require(
          !metadata.exists(
            attribute => references.contains(attribute) || declared.contains(attribute)) &&
            source.rowType().getFieldNames.containsAll(columns.asJava),
          "The materialized table definition can use only physical source columns."
        )
        SparkMaterializedView.requireBlobData(
          source,
          source.rowType().project(columns.asJava),
          "source")
        relation -> columns
    }.toMap
    val sourceTables = mutable.ArrayBuffer.empty[FileStoreTable]
    val indexes = relations.map {
      relation =>
        val table = tables(relation)
        require(table.coreOptions().dataEvolutionEnabled(), "Expected a Data Evolution source.")
        val index =
          sourceTables.indexWhere(DataEvolutionMaterializedQueryRefresh.sameSource(_, table))
        if (index >= 0) relation -> index
        else {
          sourceTables += table
          relation -> (sourceTables.size - 1)
        }
    }.toMap
    val sources = sourceTables.zipWithIndex.map {
      case (table, index) =>
        val columns = relations.filter(indexes(_) == index).flatMap(referencedColumns).distinct
        new Source(table, columns.asJava)
    }.toList
    val renderer = new QueryPlans(spark, indexes)
    target =>
      new DataEvolutionMaterializedQueryRefresh(target, sources.asJava).refresh(
        (inputs, full, sink) => {
          val versions = inputs.asScala.toSeq
          if (full) {
            renderer.stage(renderer.pin(query, versions, before = false), sink)
          } else {
            DataEvolutionMaterializedQueryRefresh.readChangedInputs(
              () => renderer.writeChanges(query, versions, sink))
          }
        })
  }

  private def sourceAttributes(plan: LogicalPlan, required: AttributeSet): Seq[Attribute] = {
    def positions: Seq[Int] = plan.output.zipWithIndex.collect {
      case (attribute, index) if required.contains(attribute) => index
    }
    plan match {
      case relation: DataSourceV2Relation =>
        (relation.output ++ relation.metadataOutput).filter(required.contains)
      case project: Project =>
        val expressions =
          project.projectList.filter(expression => required.contains(expression.toAttribute))
        sourceAttributes(project.child, AttributeSet(expressions.flatMap(_.references)))
      case union: Union =>
        val selected = positions
        union.children.flatMap(
          child => sourceAttributes(child, AttributeSet(selected.map(child.output(_)))))
      case _ =>
        // Filter conditions can add columns that the SELECT does not project.
        val needed = required ++ plan.references
        plan.children.flatMap(child => sourceAttributes(child, needed))
    }
  }

  private class QueryPlans(spark: SparkSession, indexes: Map[DataSourceV2Relation, Int]) {

    private def input(relation: DataSourceV2Relation, inputs: Seq[Input]): Input = {
      // Adding row ID metadata retains the resolved physical attributes of the original relation.
      val index = indexes.getOrElse(
        relation,
        indexes.collectFirst {
          case (original, index)
              if original.table == relation.table &&
                original.output.forall(relation.outputSet.contains) =>
            index
        }.get)
      inputs(index)
    }

    def pin(plan: LogicalPlan, inputs: Seq[Input], before: Boolean): LogicalPlan =
      plan.transformDown {
        case relation: DataSourceV2Relation =>
          val version = input(relation, inputs)
          val table = if (before) version.before() else version.after()
          if (table == null) {
            LocalRelation(relation.output)
          } else {
            SparkMaterializedQuery.pinnedRelation(relation, table)
          }
      }

    def stage(plan: LogicalPlan, sink: Target): Unit = {
      val output = SparkTypeUtils.fromPaimonRowType(sink.writeTable().rowType())
      val execution = new SparkMaterializedQuery(spark, output)
      sink.addFiles(execution.write(sink.writeTable(), PaimonUtils.createDataset(spark, plan)))
    }

    private def asScan(plan: LogicalPlan): LogicalPlan = {
      val relation = plan.asInstanceOf[DataSourceV2Relation]
      relation.withMetadataColumns()
    }

    private def rowId(plan: LogicalPlan): Attribute =
      plan.output.find(_.name == RowId).getOrElse {
        throw new IllegalArgumentException("Expected a row-tracking source.")
      }

    def writeChanges(query: LogicalPlan, inputs: Seq[Input], sink: Target): Unit = {
      affectedPlan(query, inputs).foreach {
        plan =>
          SparkMaterializedRowChanges.stage(
            spark,
            pin(plan, inputs, before = true),
            pin(plan, inputs, before = false),
            sink)
      }
    }

    private def affectedPlan(plan: LogicalPlan, inputs: Seq[Input]): Option[LogicalPlan] =
      plan match {
        case relation: DataSourceV2Relation =>
          val ranges = input(relation, inputs).ranges()
          if (ranges.isEmpty) {
            None
          } else {
            val scan = asScan(relation)
            val id = rowId(scan)
            val condition = Range
              .coalesceSorted(ranges, MaxRowRangeDisjunctions)
              .asScala
              .map {
                range =>
                  val start = range.from
                  val end = range.to
                  if (start == end) EqualTo(id, Literal(start))
                  else
                    And(GreaterThanOrEqual(id, Literal(start)), LessThanOrEqual(id, Literal(end)))
              }
              .reduceLeft[Expression](Or)
            Some(Project(relation.output, Filter(condition, scan)))
          }
        case unary @ (_: Project | _: Filter) =>
          affectedPlan(unary.children.head, inputs).map(child => unary.withNewChildren(Seq(child)))
        case branches: Union =>
          val children = branches.children.zip(branches.children.map(affectedPlan(_, inputs)))
          if (children.forall(_._2.isEmpty)) {
            None
          } else {
            val changed = children.map {
              case (child, rows) => rows.getOrElse(LocalRelation(child.output))
            }
            Some(branches.copy(children = changed))
          }
        case _ => throw new IllegalArgumentException("Expected an incremental query input.")
      }
  }
}
