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

import org.apache.paimon.CoreOptions
import org.apache.paimon.predicate.{Predicate, PredicateBuilder, TextMatch}
import org.apache.paimon.spark.SparkTable
import org.apache.paimon.spark.catalyst.plans.logical.{LateralVectorSearch, VectorRangeSearch}
import org.apache.paimon.spark.schema.PaimonMetadataColumn
import org.apache.paimon.table.InnerTable

import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, BinaryComparison, BinaryExpression, Cast, Expression, ExpressionInfo, ExprId, Literal, NamedExpression, OuterReference, SubqueryExpression}
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, CodegenFallback, ExprCode}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.plans.logical.{CTERelationDef, CTERelationRef, Filter, LogicalPlan, Union}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.{ArrayData, CharVarcharCodegenUtils, GenericArrayData}
import org.apache.spark.sql.connector.expressions.{Literal => V2Literal, NamedReference}
import org.apache.spark.sql.connector.expressions.filter.{Predicate => SparkPredicate}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{ArrayType, BooleanType, DataType, NullType, StringType}
import org.apache.spark.unsafe.types.UTF8String

/** Bind analysis settings once, before Spark moves filters or prunes the source column. */
private[spark] object BindTextMatch extends Rule[LogicalPlan] {

  private type Source = (CoreOptions, String)
  private type SourceLookup = ExprId => Option[Source]

  def register(extensions: SparkSessionExtensions): Unit = {
    Seq("match_any", "match_all").foreach {
      name =>
        val info = new ExpressionInfo(classOf[TextMatchExpression].getName, name)
        extensions.injectFunction(
          (
            FunctionIdentifier(name),
            info,
            args => {
              require(args.size == 2, s"$name requires a text value and a query")
              require(
                args.forall(arg => arg.dataType == StringType || arg.dataType == NullType),
                s"$name requires two string arguments")
              TextMatchExpression(args.head, args(1), name == "match_all")
            }))
    }
  }

  // Views can add identity casts and CHAR reads can add padding. Follow these only for
  // option binding, leaving the actual input expression intact for evaluation and pushdown.
  private def sourceAttribute(expr: Expression): Option[NamedExpression] = expr match {
    case attr: Attribute => Some(attr)
    case outer: OuterReference => Some(outer)
    case cast: Cast if cast.child.dataType == cast.dataType => sourceAttribute(cast.child)
    case call: StaticInvoke
        if call.staticObject == classOf[CharVarcharCodegenUtils] &&
          call.functionName == "readSidePadding" =>
      call.arguments.headOption.flatMap(sourceAttribute)
    case _ => None
  }

  override def apply(plan: LogicalPlan): LogicalPlan = {
    lazy val definitions = plan.collectWithSubqueries {
      case definition: CTERelationDef => definition.id -> definition
    }.toMap

    def innerTableSource(table: InnerTable, output: Seq[Attribute], id: ExprId): Option[Source] =
      output
        .find(
          attr =>
            attr.exprId == id &&
              !PaimonMetadataColumn.VECTOR_SEARCH_META_COLUMN_NAMES.contains(attr.name))
        .map(attr => (CoreOptions.fromMap(table.options()), attr.name))

    def inputSource(node: LogicalPlan, id: ExprId, outer: SourceLookup): Option[Source] =
      node.children
        .find(_.output.exists(_.exprId == id))
        .flatMap(outputSource(_, id, outer))
        .orElse(node match {
          case lvs: LateralVectorSearch =>
            innerTableSource(lvs.innerTable, lvs.vectorSearchOutput, id)
          case _ => None
        })

    def expressionSource(
        node: LogicalPlan,
        expression: Expression,
        outer: SourceLookup): Option[Source] =
      sourceAttribute(expression).flatMap {
        case OuterReference(attr) => outer(attr.exprId)
        case attr => inputSource(node, attr.exprId, outer)
      }

    def outputSource(node: LogicalPlan, id: ExprId, outer: SourceLookup): Option[Source] =
      node match {
        case relation: DataSourceV2Relation if relation.table.isInstanceOf[SparkTable] =>
          val options = relation.table.asInstanceOf[SparkTable].coreOptions
          relation.output.find(_.exprId == id).map(attr => (options, attr.name))
        case search: VectorRangeSearch =>
          innerTableSource(search.innerTable, search.output, id)
        case lvs: LateralVectorSearch =>
          if (lvs.left.output.exists(_.exprId == id)) {
            outputSource(lvs.left, id, outer)
          } else {
            lvs.projectList
              .zip(lvs.projectOutput)
              .collectFirst {
                case (Alias(child, _), attr) if attr.exprId == id => child
                case (expr, attr) if attr.exprId == id => expr
              }
              .flatMap(expressionSource(lvs, _, outer))
          }
        case ref: CTERelationRef =>
          // A CTE reference can use fresh expression IDs for its output.
          val ordinal = ref.output.indexWhere(_.exprId == id)
          definitions.get(ref.cteId).flatMap {
            definition =>
              definition.output
                .lift(ordinal)
                .flatMap(attr => outputSource(definition, attr.exprId, outer))
          }
        case _: Union =>
          // A union reuses the first branch's expression IDs. Its values can come from any branch.
          None
        case _ =>
          val aliasChild = node.expressions.collectFirst {
            case alias: Alias if alias.exprId == id => alias.child
          }
          aliasChild match {
            case Some(child) => expressionSource(node, child, outer)
            case None => inputSource(node, id, outer)
          }
      }

    def bind(input: LogicalPlan, outer: SourceLookup): LogicalPlan = input.resolveOperatorsUp {
      case node =>
        node.transformExpressionsUp {
          case subquery: SubqueryExpression =>
            val subqueryOuter: SourceLookup = id => inputSource(node, id, outer).orElse(outer(id))
            subquery.withNewPlan(bind(subquery.plan, subqueryOuter))
          case expr: TextMatchExpression =>
            expressionSource(node, expr.left, outer) match {
              case Some((options, name)) => expr.copy(options = TextMatch.options(options, name))
              case None => expr
            }
        }
    }
    bind(plan, _ => None)
  }
}

/** Also evaluates projections, dynamic queries and residual filters on unindexed rows. */
private[spark] case class TextMatchExpression(
    left: Expression,
    right: Expression,
    all: Boolean,
    options: String = "{}")
  extends BinaryExpression
  with CodegenFallback {

  override def prettyName: String = if (all) "match_all" else "match_any"

  override def dataType: DataType = BooleanType

  override protected def nullSafeEval(text: Any, query: Any): Any =
    TextMatch.matches(text.toString, query.toString, all, options)

  override protected def withNewChildrenInternal(
      newLeft: Expression,
      newRight: Expression): TextMatchExpression = copy(left = newLeft, right = newRight)
}

/** Only expose literal queries on direct Paimon columns to Spark's V2 predicate translator. */
private[spark] object PushDownTextMatch extends Rule[LogicalPlan] {

  // As with PushDownArrayPredicates, Spark translates BinaryComparison generically but its
  // SQL formatter only accepts known operators. No SQL bitwise OR takes (STRING, ARRAY<STRING>).
  val Symbol = "|"
  private val ArgsType = ArrayType(StringType, containsNull = false)

  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformUp {
    case filter @ Filter(condition, relation: DataSourceV2Relation)
        if relation.table.isInstanceOf[SparkTable] &&
          relation.table.asInstanceOf[SparkTable].coreOptions.dataEvolutionEnabled() =>
      val rewritten = condition.transformUp {
        case expr @ TextMatchExpression(attr: Attribute, lit: Literal, _, options)
            if lit.value != null && relation.outputSet.contains(attr) =>
          val values =
            Array(UTF8String.fromString(expr.prettyName), lit.value, UTF8String.fromString(options))
          PaimonTextMatch(attr, Literal(new GenericArrayData(values), ArgsType))
      }
      filter.copy(condition = rewritten)
  }

  def convert(predicate: SparkPredicate, builder: PredicateBuilder): Predicate = {
    predicate.children() match {
      case Array(ref: NamedReference, lit: V2Literal[_])
          if ref.fieldNames().length == 1 && lit.dataType() == ArgsType =>
        val args = lit.value().asInstanceOf[ArrayData]
        val name = args.getUTF8String(0).toString
        require(name == "match_any" || name == "match_all")
        builder.textMatch(
          builder.indexOf(ref.fieldNames().head),
          args.getUTF8String(1).toString,
          name == "match_all",
          args.getUTF8String(2).toString)
      case _ => throw new UnsupportedOperationException("Not a Paimon text predicate")
    }
  }
}

private[spark] case class PaimonTextMatch(left: Expression, right: Expression)
  extends BinaryComparison
  with CodegenFallback {

  override def symbol: String = PushDownTextMatch.Symbol

  override def checkInputDataTypes(): TypeCheckResult = TypeCheckResult.TypeCheckSuccess

  override protected def nullSafeEval(text: Any, literal: Any): Any = {
    val args = literal.asInstanceOf[ArrayData]
    TextMatch.matches(
      text.toString,
      args.getUTF8String(1).toString,
      args.getUTF8String(0).toString == "match_all",
      args.getUTF8String(2).toString)
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    super[CodegenFallback].doGenCode(ctx, ev)

  override protected def withNewChildrenInternal(
      newLeft: Expression,
      newRight: Expression): PaimonTextMatch = copy(left = newLeft, right = newRight)
}
