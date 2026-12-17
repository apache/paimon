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

package org.apache.paimon.spark.execution

import org.apache.paimon.spark.SparkCatalog
import org.apache.paimon.spark.catalog.SupportView
import org.apache.paimon.spark.catalyst.analysis.PaimonViewResolver
import org.apache.paimon.spark.leafnode.PaimonLeafV2CommandExec
import org.apache.paimon.view.View

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, GenericInternalRow, Literal}
import org.apache.spark.sql.catalyst.util.{quoteIdentifier, quoteIfNeeded, StringUtils}
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.types.{StructField, StructType}
import org.apache.spark.unsafe.types.UTF8String

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

case class CreatePaimonViewExec(
    spark: SparkSession,
    catalog: SupportView,
    ident: Identifier,
    queryText: String,
    viewSchema: StructType,
    columnAliases: Seq[String],
    columnComments: Seq[Option[String]],
    queryColumnNames: Seq[String],
    comment: Option[String],
    properties: Map[String, String],
    allowExisting: Boolean,
    replace: Boolean
) extends PaimonLeafV2CommandExec {

  override def output: Seq[Attribute] = Nil

  override protected def run(): Seq[InternalRow] = {
    if (queryColumnNames.nonEmpty) {
      throw new UnsupportedOperationException("queryColumnNames is not supported now")
    }

    if (columnAliases.nonEmpty && columnAliases.length != viewSchema.fields.length) {
      throw new UnsupportedOperationException(
        s"The number of column aliases (${columnAliases.length}) " +
          s"must match the number of columns (${viewSchema.fields.length})")
    }

    // Apply column aliases and comments to the view schema
    val finalSchema = applyColumnAliasesAndComments(viewSchema, columnAliases, columnComments)

    val definition = PaimonViewResolver.prepareDefinition(
      spark,
      catalog,
      ident,
      queryText,
      validate = replace,
      properties = properties)

    // Note: for replace just drop then create, this operation is non-atomic.
    if (replace) {
      catalog.dropView(ident, true)
    }

    catalog.createView(
      ident,
      finalSchema,
      definition.sql,
      comment.orNull,
      definition.properties.asJava,
      allowExisting)

    Nil
  }

  /**
   * Apply column aliases and comments to the view schema. If columnAliases is empty, the original
   * column names are used. If columnComments is empty or a specific comment is None, no comment is
   * added. The length of aliases (if non-empty) is validated before calling this method.
   */
  private def applyColumnAliasesAndComments(
      schema: StructType,
      aliases: Seq[String],
      comments: Seq[Option[String]]): StructType = {
    if (aliases.isEmpty && comments.isEmpty) {
      return schema
    }

    val fields = schema.fields.zipWithIndex.map {
      case (field, index) =>
        val newName = if (aliases.nonEmpty) aliases(index) else field.name
        val newComment = if (index < comments.length) comments(index) else None

        val newField = StructField(newName, field.dataType, field.nullable, field.metadata)

        newComment match {
          case Some(c) => newField.withComment(c)
          case None => newField
        }
    }

    StructType(fields)
  }

  override def simpleString(maxFields: Int): String = {
    s"CreatePaimonViewExec: $ident"
  }
}

case class DropPaimonViewExec(catalog: SupportView, ident: Identifier, ifExists: Boolean)
  extends PaimonLeafV2CommandExec {

  override lazy val output: Seq[Attribute] = Nil

  override protected def run(): Seq[InternalRow] = {
    catalog.dropView(ident, ifExists)
    Nil
  }

  override def simpleString(maxFields: Int): String = {
    s"DropPaimonViewExec: $ident"
  }
}

case class ShowPaimonViewsExec(
    output: Seq[Attribute],
    catalog: SupportView,
    namespace: Seq[String],
    pattern: Option[String])
  extends PaimonLeafV2CommandExec {

  override protected def run(): Seq[InternalRow] = {
    val rows = new ArrayBuffer[InternalRow]()
    catalog.listViews(namespace.toArray).asScala.map {
      viewName =>
        if (pattern.forall(StringUtils.filterPattern(Seq(viewName), _).nonEmpty)) {
          rows += new GenericInternalRow(
            Array(
              UTF8String.fromString(namespace.mkString(".")),
              UTF8String.fromString(viewName),
              false))
        }
    }
    rows.toSeq
  }

  override def simpleString(maxFields: Int): String = {
    s"ShowPaimonViewsExec: $namespace"
  }
}

case class ShowCreatePaimonViewExec(output: Seq[Attribute], catalog: SupportView, ident: Identifier)
  extends PaimonLeafV2CommandExec {

  private def nestedNamespaces: Boolean = catalog match {
    case c: SparkCatalog => c.supportsNestedNamespaces()
    case _ => false
  }

  override protected def run(): Seq[InternalRow] = {
    val view = catalog.loadView(ident)

    val builder = new StringBuilder
    val name = if (nestedNamespaces) {
      (Seq(catalog.paimonCatalogName()) ++ ident.namespace() :+ ident.name())
        .map(quoteIdentifier)
        .mkString(".")
    } else view.fullName()
    builder ++= s"CREATE VIEW $name "
    showDataColumns(view, builder)
    showComment(view, builder)
    showProperties(view, builder)
    builder ++= s"AS\n${view.query(SupportView.DIALECT)}\n"

    Seq(new GenericInternalRow(values = Array(UTF8String.fromString(builder.toString))))
  }

  private def showDataColumns(view: View, builder: StringBuilder): Unit = {
    if (view.rowType().getFields.size() > 0) {
      val viewColumns = view.rowType().getFields.asScala.map {
        f =>
          val comment =
            if (f.description() != null) s" COMMENT ${Literal(f.description()).sql}" else ""
          val name = if (nestedNamespaces) quoteIdentifier(f.name) else quoteIfNeeded(f.name)
          // view columns shouldn't have data type info
          s"$name$comment"
      }
      builder ++= concatByMultiLines(viewColumns)
    }
  }

  private def showComment(view: View, builder: StringBuilder): Unit = {
    if (view.comment().isPresent) {
      builder ++= s"COMMENT ${Literal(view.comment().get()).sql}\n"
    }
  }

  private def showProperties(view: View, builder: StringBuilder): Unit = {
    val visible = PaimonViewResolver
      .definitionOf(view)
      .properties
      .toSeq
      .filterNot(_._1 == PaimonViewResolver.ViewContext)
    if (visible.nonEmpty) {
      val props = visible.sortBy(_._1).map {
        case (key, value) =>
          s"${Literal(key).sql} = ${Literal(value).sql}"
      }
      builder ++= s"TBLPROPERTIES ${concatByMultiLines(props)}"
    }
  }

  private def concatByMultiLines(iter: Iterable[String]): String = {
    iter.mkString("(\n  ", ",\n  ", ")\n")
  }

  override def simpleString(maxFields: Int): String = {
    s"ShowCreatePaimonViewExec: $ident"
  }
}

case class DescribePaimonViewExec(
    output: Seq[Attribute],
    catalog: SupportView,
    ident: Identifier,
    isExtended: Boolean)
  extends PaimonLeafV2CommandExec {

  override protected def run(): Seq[InternalRow] = {
    val rows = new ArrayBuffer[InternalRow]()
    val view = catalog.loadView(ident)

    describeColumns(view, rows)
    if (isExtended) {
      describeExtended(view, rows)
    }

    rows.toSeq
  }

  private def describeColumns(view: View, rows: ArrayBuffer[InternalRow]) = {
    view
      .rowType()
      .getFields
      .asScala
      .map(f => rows += row(f.name(), f.`type`().toString, f.description()))
  }

  private def describeExtended(view: View, rows: ArrayBuffer[InternalRow]) = {
    rows += row("", "", "")
    rows += row("# Detailed View Information", "", "")
    rows += row("Name", view.fullName(), "")
    rows += row("Comment", view.comment().orElse(""), "")
    rows += row("View Text", view.query(SupportView.DIALECT), "")
    rows += row(
      "View Query Output Columns",
      view.rowType().getFieldNames.asScala.mkString("[", ", ", "]"),
      "")
    rows += row(
      "View Properties",
      PaimonViewResolver
        .definitionOf(view)
        .properties
        .toSeq
        .filterNot(_._1 == PaimonViewResolver.ViewContext)
        .sortBy(_._1)
        .map { case (k, v) => s"$k=$v" }
        .mkString("[", ", ", "]"),
      ""
    )
  }

  private def row(s1: String, s2: String, s3: String): InternalRow = {
    new GenericInternalRow(
      values =
        Array(UTF8String.fromString(s1), UTF8String.fromString(s2), UTF8String.fromString(s3)))
  }

  override def simpleString(maxFields: Int): String = {
    s"DescribePaimonViewExec: $ident"
  }
}
