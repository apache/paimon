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

package org.apache.paimon.spark.catalyst.analysis

import org.apache.paimon.spark.{PostponeMergeOnRead, SparkTable}
import org.apache.paimon.spark.catalyst.analysis.expressions.ExpressionHelper
import org.apache.paimon.spark.catalyst.optimizer.OptimizeMetadataOnlyDeleteFromPaimonTable
import org.apache.paimon.spark.commands.StoredKeyBucket
import org.apache.paimon.spark.schema.PaimonMetadataColumn.{charKeyBucketColumn, writesExactCharKeys}
import org.apache.paimon.table.{BucketMode, FileStoreTable, Table}
import org.apache.paimon.types.CharType

import org.apache.spark.sql.catalyst.{FunctionIdentifier, SQLConfHelper}
import org.apache.spark.sql.catalyst.analysis.{EliminateSubqueryAliases, FunctionRegistry}
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Attribute, AttributeReference, AttributeSet, BinaryComparison, BinaryExpression, Cast, EndsWith, EqualNullSafe, EqualTo, Expression, ExprId, GetStructField, GreaterThan, GreaterThanOrEqual, If, In, InheritAnalysisRules, IsNotNull, IsNull, Length, LessThan, LessThanOrEqual, Literal, Not, Or, OuterReference, RuntimeReplaceable, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{Assignment, LogicalPlan, MergeIntoTable, Project, UpdateTable}
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, MetadataColumnHelper}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.sql.types.{NullType, StringType}
import org.apache.spark.unsafe.types.UTF8String

import java.util.Arrays

import scala.collection.JavaConverters._
import scala.util.Try

trait RowLevelHelper extends SQLConfHelper {

  val operation: RowLevelOp

  protected def checkPaimonTable(table: Table): Unit = {
    operation.checkValidity(table)
  }

  protected def checkSubquery(condition: Expression): Unit = {
    if (SubqueryExpression.hasSubquery(condition)) {
      throw new RuntimeException(
        s"Subqueries are not supported in $condition operation (condition = $condition).")
    }
  }

  protected def validUpdateAssignment(
      output: AttributeSet,
      primaryKeys: Seq[String],
      assignments: Seq[Assignment]): Boolean = {
    !primaryKeys.exists {
      primaryKey => isUpdateExpressionToPrimaryKey(output, assignments, primaryKey)
    }
  }

  // Check whether there is an update expression related to primary key.
  protected def isUpdateExpressionToPrimaryKey(
      output: AttributeSet,
      expressions: Seq[Expression],
      primaryKey: String): Boolean = {
    val resolver = conf.resolver

    // Check whether this attribute is same to primary key and is from target table.
    def isTargetPrimaryKey(attr: AttributeReference): Boolean = {
      resolver(primaryKey, attr.name) && output.contains(attr)
    }

    expressions
      .filterNot {
        case BinaryExpression(left, right) => left == right
        case Assignment(key, value) => key == value
        case _ => false
      }
      .exists {
        case EqualTo(left: AttributeReference, right: AttributeReference) =>
          isTargetPrimaryKey(left) || isTargetPrimaryKey(right)
        case Assignment(key: AttributeReference, _) =>
          isTargetPrimaryKey(key)
        case _ => false
      }
  }

  protected def shouldFallbackToV1(table: SparkTable): Boolean = {
    !SparkTable.supportsV2RowLevelOps(table)
  }

  // `SparkTable.supportsV2RowLevelOps` controls whether the table exposes Spark row-level
  // capability at all. These per-operation checks are the remaining V1 fallbacks for cases Spark's
  // V2 rewrite cannot safely handle: metadata-only DELETE, non-rewritable UPDATE/MERGE, or
  // assignments that have not been aligned yet.
  /** Determines if DataSourceV2 delete is not supported for the given table. */
  protected def shouldFallbackToV1Delete(table: SparkTable, condition: Expression): Boolean = {
    shouldFallbackToV1(table) ||
    OptimizeMetadataOnlyDeleteFromPaimonTable.isMetadataOnlyDelete(
      table.getTable.asInstanceOf[FileStoreTable],
      condition)
  }

  /** Determines whether UPDATE falls back to V1, avoiding alignment for V1-only tables. */
  protected def shouldFallbackToV1Update(
      table: SparkTable,
      updateTable: => UpdateTable): Boolean = {
    shouldFallbackToV1(table) ||
    !updateTable.rewritable ||
    !updateTable.aligned
  }

  /** Determines if DataSourceV2 merge into is not supported for the given table. */
  protected def shouldFallbackToV1MergeInto(m: MergeIntoTable): Boolean = {
    val relation = PaimonRelation.getPaimonRelation(m.targetTable)
    val table = relation.table.asInstanceOf[SparkTable]
    shouldFallbackToV1(table) ||
    !m.rewritable ||
    !m.aligned
  }

  /**
   * Rewrites references to the attributes of `from` into the positionally matching attributes of
   * `to`. Both come from the same table, so they line up 1:1; attributes that already share an
   * exprId (every non-CHAR column) are left alone.
   */
  protected def relationAttributeRewriter(
      from: Seq[Attribute],
      to: Seq[Attribute]): Expression => Expression = {
    require(
      from.size == to.size,
      s"Table output ${from.mkString(", ")} does not line up with relation output " +
        s"${to.mkString(", ")}.")
    val mapping: Map[ExprId, Attribute] = from
      .zip(to)
      .collect { case (f, t) if f.exprId != t.exprId => f.exprId -> t }
      .toMap
    ExpressionHelper.rewriteAttributes(mapping)
  }

  /**
   * The analyzer reads a CHAR column of `target` through a `readSidePadding` Project over
   * `relation`, but a V1 command plans on `relation` and reads the stored value. Maps both the
   * Project's attribute and the relation's attribute of each such column to its padded value.
   * Partition columns are padded too, as the stored partition value may lack the padding.
   */
  protected def readSidePaddedColumns(
      target: LogicalPlan,
      relation: DataSourceV2Relation): Map[ExprId, Expression] =
    EliminateSubqueryAliases(target) match {
      case Project(projectList, child) if child eq relation =>
        projectList
          .zip(relation.output)
          .zip(target.output)
          .flatMap {
            case ((alias: Alias, attr), qualified) =>
              val padded = alias.child.transform {
                case a: AttributeReference if a.exprId == attr.exprId =>
                  a.withQualifier(qualified.qualifier)
              }
              Seq(alias.exprId -> padded, attr.exprId -> padded)
            case _ => Nil
          }
          .toMap
      case _ => Map.empty
    }

  /**
   * Replaces each reference to a key of `padded` with its padded value, outer references in
   * subqueries included. Apply it to what a statement reads: not to assignment keys, and before
   * alignment adds the unassigned columns, which keep their stored values.
   */
  protected def padReads(padded: Map[ExprId, Expression])(expression: Expression): Expression = {
    def padOuterReferences(plan: LogicalPlan): LogicalPlan = plan.transform {
      case p =>
        p.transformExpressionsUp {
          case OuterReference(attr) if padded.contains(attr.exprId) =>
            padded(attr.exprId).transform { case a: AttributeReference => OuterReference(a) }
        }
    }

    def pad(e: Expression): Expression = e match {
      case attr: AttributeReference => padded.getOrElse(attr.exprId, attr)
      case subquery: SubqueryExpression => subquery.withNewPlan(padOuterReferences(subquery.plan))
      case other => other.mapChildren(pad)
    }

    if (padded.isEmpty) expression else pad(expression)
  }

  protected def padScanCondition(
      condition: Expression,
      padded: Map[ExprId, Expression],
      partitionKeys: Set[String]): Expression = {
    def rawCharPartition(column: Expression): Option[Attribute] = {
      val rawColumn = column match {
        case cast: Cast if cast.dataType == cast.child.dataType => cast.child
        case other => other
      }
      rawColumn match {
        case attr: AttributeReference
            if padded.contains(attr.exprId) && partitionKeys.contains(attr.name) &&
              attr.dataType == StringType =>
          // Spark can analyze this candidate again when the command builds its read Dataset.
          // A raw partition attribute must not ask Spark to pad a comparison's operands.
          Some(CharVarcharUtils.cleanAttrMetadata(attr))
        case _ => None
      }
    }

    def stringLiteral(expression: Expression): Option[UTF8String] = {
      if (
        expression.foldable &&
        (expression.dataType == StringType || expression.dataType == NullType)
      ) {
        Try(expression.eval().asInstanceOf[UTF8String]).toOption
      } else {
        None
      }
    }

    def fixedByPadding(column: Attribute, value: UTF8String): Boolean = {
      val readExpression = padded(column.exprId)
      // The condition may reference the alias produced by Spark's padding projection.
      // Substitute the projection's input attribute, whose expression ID can differ.
      val references = readExpression.references
      if (references.size != 1) {
        return false
      }
      val input = references.head
      val fixed = readExpression.transform {
        case attr: AttributeReference if attr.exprId == input.exprId => Literal(value)
      }
      fixed.deterministic && Try(fixed.eval() == value).getOrElse(false)
    }

    def rawCandidates(
        column: Expression,
        value: Expression,
        nullSafe: Boolean = false): Option[Expression] = {
      rawCharPartition(column).flatMap {
        attr =>
          stringLiteral(value).map {
            case text: UTF8String =>
              val trimmed = text.trimRight()
              val trailingSpaces = text.numBytes() - trimmed.numBytes()
              if (trailingSpaces == 0) {
                In(attr, Seq(Literal(text)))
              } else if (text.numBytes().toLong * (trailingSpaces + 1L) <= 4096L) {
                val length = text.numChars()
                In(attr, (0 to trailingSpaces).map(n => Literal(text.substring(0, length - n))))
              } else {
                // All raw spellings fall in this binary range. Listing them for wide
                // CHAR values would allocate a quadratic number of literal bytes.
                And(
                  GreaterThanOrEqual(attr, Literal(trimmed)),
                  LessThanOrEqual(attr, Literal(text)))
              }
            case null if nullSafe => IsNull(attr)
            case null => Literal.FalseLiteral
          }
      }
    }

    def orderedCandidate(
        column: Expression,
        value: Expression,
        upper: Boolean,
        inclusive: Boolean): Option[Expression] = {
      for (attr <- rawCharPartition(column); text <- stringLiteral(value)) yield {
        if (text == null) {
          Literal.FalseLiteral
        } else if (upper) {
          if (inclusive) LessThanOrEqual(attr, Literal(text)) else LessThan(attr, Literal(text))
        } else {
          // Padding only changes the comparison when the raw key is a prefix of the bound
          // (possibly the whole bound). A padded literal with no byte below a space keeps
          // such prefixes at or below the bound. For other literals, widen to a safe prefix.
          val bytes = text.getBytes
          if (!bytes.exists(b => b >= 0 && b < 32) && fixedByPadding(attr, text)) {
            if (inclusive) GreaterThanOrEqual(attr, Literal(text.trimRight()))
            else GreaterThan(attr, Literal(text))
          } else {
            val end = bytes.indexWhere(b => b >= 0 && b <= 32)
            val prefix =
              if (end == -1) text else UTF8String.fromBytes(Arrays.copyOf(bytes, end))
            GreaterThanOrEqual(attr, Literal(prefix))
          }
        }
      }
    }

    def negatedCandidates(
        column: Expression,
        values: Seq[Expression],
        nullSafe: Boolean = false): Option[Expression] = {
      rawCharPartition(column).flatMap {
        attr =>
          val literals = values.flatMap(stringLiteral)
          if (literals.size != values.size) {
            None
          } else if (literals.contains(null)) {
            Some(if (nullSafe) IsNotNull(attr) else Literal.FalseLiteral)
          } else {
            val excluded = literals.filter(fixedByPadding(attr, _)).map(Literal(_))
            if (excluded.isEmpty) {
              None
            } else {
              val notIn = Not(In(attr, excluded))
              Some(if (nullSafe) Or(IsNull(attr), notIn) else notIn)
            }
          }
      }
    }

    def disjunction(predicates: IndexedSeq[Expression]): Expression = {
      if (predicates.size == 1) {
        predicates.head
      } else {
        val (left, right) = predicates.splitAt(predicates.size / 2)
        Or(disjunction(left), disjunction(right))
      }
    }

    def unpaddedPartition(column: Expression): Boolean = column match {
      case attr: AttributeReference =>
        partitionKeys.contains(attr.name) && !padded.contains(attr.exprId)
      case _ => false
    }

    def rawFilter(predicate: Expression): Option[Expression] = predicate match {
      case comparison: BinaryComparison
          if (unpaddedPartition(comparison.left) && comparison.right.isInstanceOf[Literal]) ||
            (unpaddedPartition(comparison.right) && comparison.left.isInstanceOf[Literal]) =>
        Some(comparison)
      case in @ In(column, values)
          if unpaddedPartition(column) && values.forall(_.isInstanceOf[Literal]) =>
        Some(in)
      case check @ IsNull(column) if unpaddedPartition(column) => Some(check)
      case check @ IsNotNull(column) if unpaddedPartition(column) => Some(check)
      case And(left, right) =>
        val lhs = rawFilter(left)
        val rhs = rawFilter(right)
        lhs.flatMap(a => rhs.map(b => And(a, b))).orElse(lhs).orElse(rhs)
      case Or(left, right) =>
        for (lhs <- rawFilter(left); rhs <- rawFilter(right)) yield Or(lhs, rhs)
      case EqualTo(left, right) =>
        rawCandidates(left, right).orElse(rawCandidates(right, left))
      case EqualNullSafe(left, right) =>
        rawCandidates(left, right, nullSafe = true)
          .orElse(rawCandidates(right, left, nullSafe = true))
      case LessThan(left, right) =>
        orderedCandidate(left, right, upper = true, inclusive = false)
          .orElse(orderedCandidate(right, left, upper = false, inclusive = false))
      case LessThanOrEqual(left, right) =>
        orderedCandidate(left, right, upper = true, inclusive = true)
          .orElse(orderedCandidate(right, left, upper = false, inclusive = true))
      case GreaterThan(left, right) =>
        orderedCandidate(left, right, upper = false, inclusive = false)
          .orElse(orderedCandidate(right, left, upper = true, inclusive = false))
      case GreaterThanOrEqual(left, right) =>
        orderedCandidate(left, right, upper = false, inclusive = true)
          .orElse(orderedCandidate(right, left, upper = true, inclusive = true))
      case Not(EqualTo(left, right)) =>
        negatedCandidates(left, Seq(right)).orElse(negatedCandidates(right, Seq(left)))
      case Not(EqualNullSafe(left, right)) =>
        negatedCandidates(left, Seq(right), nullSafe = true)
          .orElse(negatedCandidates(right, Seq(left), nullSafe = true))
      case Not(In(column, values)) =>
        negatedCandidates(column, values)
      case Not(LessThan(left, right)) =>
        rawFilter(GreaterThanOrEqual(left, right))
      case Not(LessThanOrEqual(left, right)) =>
        rawFilter(GreaterThan(left, right))
      case Not(GreaterThan(left, right)) =>
        rawFilter(LessThanOrEqual(left, right))
      case Not(GreaterThanOrEqual(left, right)) =>
        rawFilter(LessThan(left, right))
      case Not(And(left, right)) =>
        rawFilter(Or(Not(left), Not(right)))
      case Not(Or(left, right)) =>
        rawFilter(And(Not(left), Not(right)))
      case Not(Not(child)) =>
        rawFilter(child)
      case IsNull(column) =>
        rawCharPartition(column).map(IsNull(_))
      case IsNotNull(column) =>
        rawCharPartition(column).map(IsNotNull(_))
      case In(column, values) if values.nonEmpty =>
        val filters = values.flatMap(rawCandidates(column, _))
        if (filters.size != values.size) {
          None
        } else {
          val lists = filters.collect { case in: In => in }
          val ranges = filters.filterNot(_.isInstanceOf[In])
          val alternatives =
            if (lists.isEmpty) ranges else In(lists.head.value, lists.flatMap(_.list)) +: ranges
          Some(disjunction(alternatives.toIndexedSeq))
        }
      case _ => None
    }

    def residual(predicate: Expression): Expression = predicate match {
      case And(left, right) => And(residual(left), residual(right))
      // Filters and join matches only accept TRUE. IF preserves those matches and keeps
      // Spark from factoring common OR branches out of the pushable conjunct.
      case Or(left, right) => If(residual(left), Literal.TrueLiteral, residual(right))
      case other => other
    }

    val exact = padReads(padded)(condition)
    // Match possible raw spellings for pruning and keep the padded predicate for SQL semantics.
    if (
      condition.references.exists(
        attr =>
          padded.contains(attr.exprId) &&
            partitionKeys.contains(attr.name))
    ) {
      val comparisons = condition.transform {
        // Spark 4 keeps BETWEEN until optimization, after this pruning rule has run.
        case between: RuntimeReplaceable with InheritAnalysisRules
            if between.prettyName == "between" =>
          between.replacement match {
            // With inlining enabled, Spark has already analyzed both comparisons and
            // may have padded their literals. Keep those bounds for pruning.
            case range: And => range
            case _ =>
              between.parameters match {
                case Seq(column, lower, upper)
                    if rawCharPartition(column).nonEmpty &&
                      stringLiteral(lower).isDefined && stringLiteral(upper).isDefined =>
                  And(GreaterThanOrEqual(column, lower), LessThanOrEqual(column, upper))
                case _ => between
              }
          }
      }
      rawFilter(comparisons).fold(exact)(And(_, residual(exact)))
    } else {
      exact
    }
  }

}

object RowLevelHelper {

  /**
   * Returns the scan for writing back rows with CHAR data keys, and the value to write for a key
   * given its stored value. The value fails the row when its original key and bucket cannot be
   * verified.
   */
  private[spark] def charKeyWriteback(
      relation: DataSourceV2Relation,
      table: FileStoreTable): (DataSourceV2Relation, (Attribute, Expression) => Expression) = {
    val (scan, preserved) = charKeyCheck(relation, table)
    if (PostponeMergeOnRead.usesCustomSource(table)) {
      (scan, (_, value) => requireCharKey(preserved, value))
    } else {
      // ORC drops the trailing spaces of a CHAR key when reading, and neither the file nor the
      // bucket always tells which spelling was written. A key that fills its declared length has
      // no spaces to lose. A key that keeps trailing spaces would lose them in an ORC file.
      val writesOrc = !writesExactCharKeys(table)
      val write = (key: Attribute, value: Expression) => {
        val exact = table.rowType().getField(key.name).`type`() match {
          case char: CharType => Or(preserved, EqualTo(Length(value), Literal(char.getLength)))
          case _ => preserved
        }
        val check = if (writesOrc) And(exact, Not(EndsWith(value, Literal(" ")))) else exact
        requireCharKey(check, value)
      }
      (scan, write)
    }
  }

  private def charKeyCheck(
      relation: DataSourceV2Relation,
      table: FileStoreTable): (DataSourceV2Relation, Expression) = {
    // This reader cannot expose the split metadata needed to verify a data key.
    if (PostponeMergeOnRead.usesCustomSource(table)) {
      return (relation, Literal.FalseLiteral)
    }
    val name = charKeyBucketColumn(table).name
    val (scan, bucketInfo) = relation.output.find(_.name == name) match {
      case Some(existing) => (relation, existing)
      case None =>
        // Spark may expose only the metadata already projected for the user predicate.
        val attr = relation.metadataOutput.find(_.name == name).getOrElse {
          val dataOnly = SparkShimLoader.shim.copyDataSourceV2Relation(
            relation,
            relation.table,
            relation.output.filterNot(_.isMetadataCol))
          dataOnly.metadataOutput.find(_.name == name).get
        }
        val withBucket = SparkShimLoader.shim.copyDataSourceV2Relation(
          relation,
          relation.table,
          relation.output :+ attr)
        (withBucket, attr)
    }
    val bucketCount = table.bucketMode() match {
      case BucketMode.HASH_FIXED => Some(Literal(table.coreOptions().bucket()))
      case BucketMode.POSTPONE_MODE => Some(GetStructField(bucketInfo, 1))
      case _ => None
    }
    val check = bucketCount
      .map {
        count =>
          // Compaction can preserve a file's original bucket while rewriting a historical ORC
          // key with its trailing spaces already removed by the reader.
          val keys = table
            .schema()
            .bucketKeys()
            .asScala
            .map(name => relation.output.find(_.name == name).get)
            .toSeq
          EqualTo(
            GetStructField(bucketInfo, 0),
            StoredKeyBucket(
              keys,
              count,
              table.schema().logicalBucketKeyType(),
              table.coreOptions()))
      }
      .getOrElse(IsNotNull(bucketInfo))
    (scan, check)
  }

  private[spark] def requireCharKey(
      check: Expression,
      value: Expression,
      message: String =
        "Cannot preserve the stored CHAR primary key: unsupported file format or mismatched bucket.")
      : Expression = {
    val error = FunctionRegistry.builtin.lookupFunction(
      FunctionIdentifier("raise_error"),
      Seq(Literal(message)))
    If(check, value, Cast(error, value.dataType))
  }
}
