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

import org.apache.paimon.schema.TableSchema
import org.apache.paimon.table.{DelegatedFileStoreTable, FileStoreTable}
import org.apache.paimon.table.materialized.DataEvolutionMaterializedQueryRefresh
import org.apache.paimon.table.materialized.DataEvolutionMaterializedQueryRefresh.{Input, Source, Target}
import org.apache.paimon.table.source.{InnerTableScan, ReadBuilder, ReadBuilderImpl}
import org.apache.paimon.utils.Range

import org.apache.spark.sql.{PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet, MetadataAttribute}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LocalRelation, LogicalPlan, Project, Union}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation

import java.util.{List => JList, Map => JMap}

import scala.collection.JavaConverters._
import scala.collection.mutable

/** Builds snapshot-pinned Spark plans for compound projections. */
private[spark] object SparkMaterializedQueryRefresh {

  def bind(spark: SparkSession, query: LogicalPlan): FileStoreTable => Unit = {
    require(
      query.exists(_.isInstanceOf[Union]) && !query.exists {
        case _: Project | _: Filter | _: Union | _: DataSourceV2Relation => false
        case _ => true
      },
      "Query refresh requires UNION ALL over Data Evolution tables."
    )
    val bindings = query.collect { case relation: DataSourceV2Relation => relation }
    val relations = bindings.distinct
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
    val bindingOrder = bindings.map(relation => Int.box(indexes(relation))).asJava
    target =>
      new DataEvolutionMaterializedQueryRefresh(target, sources.asJava, bindingOrder).refresh(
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

  final private case class RowRangeTable(input: FileStoreTable, ranges: JList[Range])
    extends DelegatedFileStoreTable(input) {

    override def newReadBuilder(): ReadBuilder = new RowRangeReadBuilder(input, ranges)

    override def copy(options: JMap[String, String]): FileStoreTable =
      RowRangeTable(input.copy(options), ranges)

    override def copy(schema: TableSchema): FileStoreTable =
      RowRangeTable(input.copy(schema), ranges)

    override def copyWithoutQueryAuth(): FileStoreTable =
      RowRangeTable(input.copyWithoutQueryAuth(), ranges)

    override def copyWithoutTimeTravel(options: JMap[String, String]): FileStoreTable =
      RowRangeTable(input.copyWithoutTimeTravel(options), ranges)

    override def copyWithLatestSchema(): FileStoreTable =
      RowRangeTable(input.copyWithLatestSchema(), ranges)

    override def switchToBranch(branch: String): FileStoreTable =
      RowRangeTable(input.switchToBranch(branch), ranges)

    override def equals(other: Any): Boolean = other match {
      case that: RowRangeTable => super.equals(that) && ranges == that.ranges
      case _ => false
    }
  }

  private class RowRangeReadBuilder(input: FileStoreTable, @transient ranges: JList[Range])
    extends ReadBuilderImpl(input) {

    // Readers use the ranges in their splits. Keep the full range list on the driver.
    override def newScan(): InnerTableScan =
      super.newScan().asInstanceOf[InnerTableScan].withRowRanges(ranges)
  }

  private class QueryPlans(spark: SparkSession, indexes: Map[DataSourceV2Relation, Int]) {

    def pin(
        plan: LogicalPlan,
        inputs: Seq[Input],
        before: Boolean,
        changedOnly: Boolean = false): LogicalPlan =
      plan.transformDown {
        case relation: DataSourceV2Relation =>
          val version = inputs(indexes(relation))
          val ranges = if (changedOnly) Some(version.ranges()) else None
          val table =
            if (ranges.exists(_.isEmpty)) null
            else if (before) version.before()
            else version.after()
          if (table == null) {
            LocalRelation(relation.output)
          } else {
            SparkMaterializedQuery.pinnedRelation(
              relation,
              ranges.map(RowRangeTable(table, _)).getOrElse(table),
              allowAggregation = ranges.isEmpty)
          }
      }

    def stage(plan: LogicalPlan, sink: Target): Unit = {
      val output = SparkTypeUtils.fromPaimonRowType(sink.writeTable().rowType())
      val execution = new SparkMaterializedQuery(spark, output)
      sink.addFiles(execution.write(sink.writeTable(), PaimonUtils.createDataset(spark, plan)))
    }

    def writeChanges(query: LogicalPlan, inputs: Seq[Input], sink: Target): Unit = {
      if (inputs.exists(!_.ranges().isEmpty)) {
        SparkMaterializedRowChanges.stage(
          spark,
          pin(query, inputs, before = true, changedOnly = true),
          pin(query, inputs, before = false, changedOnly = true),
          sink)
      }
    }
  }
}
