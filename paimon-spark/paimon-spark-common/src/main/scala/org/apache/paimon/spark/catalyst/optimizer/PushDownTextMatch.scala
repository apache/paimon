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

import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, BinaryComparison, BinaryExpression, Cast, Expression, ExpressionInfo, ExprId, Literal, OuterReference, SubqueryExpression}
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, CodegenFallback, ExprCode}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.plans.logical.{CTERelationDef, CTERelationRef, Filter, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.{ArrayData, CharVarcharCodegenUtils, GenericArrayData}
import org.apache.spark.sql.connector.expressions.{Literal => V2Literal, NamedReference}
import org.apache.spark.sql.connector.expressions.filter.{Predicate => SparkPredicate}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{ArrayType, BooleanType, DataType, NullType, StringType}
import org.apache.spark.unsafe.types.UTF8String

import scala.collection.mutable

/** Bind analysis settings once, before Spark moves filters or prunes the source column. */
private[spark] object BindTextMatch extends Rule[LogicalPlan] {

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
  private def sourceAttribute(expr: Expression): Option[Attribute] = expr match {
    case attr: Attribute => Some(attr)
    case OuterReference(attr) => sourceAttribute(attr)
    case cast: Cast if cast.child.dataType == cast.dataType => sourceAttribute(cast.child)
    case call: StaticInvoke
        if call.staticObject == classOf[CharVarcharCodegenUtils] &&
          call.functionName == "readSidePadding" =>
      call.arguments.headOption.flatMap(sourceAttribute)
    case _ => None
  }

  override def apply(plan: LogicalPlan): LogicalPlan = {
    lazy val columns = {
      val sources = mutable.Map.empty[ExprId, (CoreOptions, String)]
      val definitions = mutable.Map.empty[Long, Seq[Attribute]]
      def inherit(source: Attribute, target: ExprId): Unit =
        sources.get(source.exprId).foreach(options => sources.put(target, options))

      def collectSources(input: LogicalPlan): Unit = input.foreachUp {
        case relation: DataSourceV2Relation if relation.table.isInstanceOf[SparkTable] =>
          val options = relation.table.asInstanceOf[SparkTable].coreOptions
          relation.output.foreach(attr => sources.put(attr.exprId, (options, attr.name)))
        case definition: CTERelationDef =>
          definitions.put(definition.id, definition.output)
        case ref: CTERelationRef =>
          // Each reference to a CTE can have fresh expression IDs, in definition order.
          definitions.get(ref.cteId).foreach {
            output =>
              output.zip(ref.output).foreach { case (source, attr) => inherit(source, attr.exprId) }
          }
        case node =>
          node.subqueries.foreach(collectSources)
          node.expressions.foreach {
            case alias: Alias =>
              sourceAttribute(alias.child).foreach(inherit(_, alias.exprId))
            case _ =>
          }
      }
      collectSources(plan)
      sources
    }
    // Subqueries can refer to both outer columns and CTEs defined in the enclosing plan.
    def bind(input: LogicalPlan): LogicalPlan = input.resolveExpressions {
      case subquery: SubqueryExpression => subquery.withNewPlan(bind(subquery.plan))
      case expr: TextMatchExpression =>
        sourceAttribute(expr.left).flatMap(attr => columns.get(attr.exprId)) match {
          case Some((options, name)) => expr.copy(options = TextMatch.options(options, name))
          case None => expr
        }
    }
    bind(plan)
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
