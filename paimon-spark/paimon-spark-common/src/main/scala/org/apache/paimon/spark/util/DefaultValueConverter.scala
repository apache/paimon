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

package org.apache.paimon.spark.util

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.UnresolvedFunction
import org.apache.spark.sql.catalyst.expressions.{Alias, Cast, CreateNamedStruct, Expression, Literal}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

import java.nio.charset.StandardCharsets
import java.util.Locale

import scala.collection.mutable
import scala.util.Try
import scala.util.control.NonFatal

/**
 * Converts complex column defaults between Spark SQL and the literal Paimon stores.
 *
 * <p>Inside a stored ARRAY, MAP or STRUCT literal, only double quotes quote a string, a backslash
 * makes the next character stand for itself, and only an unquoted lowercase `null` is SQL NULL.
 * Scalar defaults are stored as the SQL text and are not changed here.
 */
object DefaultValueConverter {

  /**
   * Translates an ARRAY, MAP or STRUCT of literals to the stored literal. Any other default,
   * including one with an expression that is not a literal, is returned as it was written.
   */
  def toPaimonDefaultValue(sql: String): String = {
    if (sql == null) {
      return null
    }
    val parsed =
      try {
        SparkSession.active.sessionState.sqlParser.parseExpression(sql)
      } catch {
        // not Spark SQL, for example the bracket format [a, b]
        case NonFatal(_) => return sql
      }
    parsed match {
      case ComplexValue(_, _) => toStoredLiteral(parsed, sql).getOrElse(sql)
      case _ => sql
    }
  }

  /**
   * Renders the strings of a stored complex literal as SQL strings, so that Spark reads the same
   * value even if it takes double quotes for identifiers. Text that [[toPaimonDefaultValue]] does
   * not produce, such as SQL text stored by earlier versions, is returned unchanged.
   */
  def toSparkDefaultValue(stored: String): String =
    replaceStrings(stored)(toSqlString).getOrElse(stored)

  /**
   * Parses a stored default for Spark. The strings of a stored complex literal become typed
   * literals without passing through the parser, whose reading of them depends on the session.
   */
  def toSparkExpression(stored: String): Expression = {
    val parser = SparkSession.active.sessionState.sqlParser
    val strings = mutable.Map.empty[String, UTF8String]
    val withPlaceholders = replaceStrings(stored) {
      value =>
        val placeholder = s"string_${strings.size}"
        strings.put(placeholder, UTF8String.fromString(value))
        s"'$placeholder'"
    }
    withPlaceholders
      // the string of a typed literal such as DATE "2024-01-01" cannot be replaced
      .flatMap(sql => Try(parser.parseExpression(sql)).toOption)
      .map(_.transform {
        case l @ Literal(s: UTF8String, _) if strings.contains(s.toString) =>
          l.copy(value = strings(s.toString))
      })
      .getOrElse(parser.parseExpression(stored))
  }

  /** Replaces the strings of a stored complex literal, or returns None for any other text. */
  private def replaceStrings(stored: String)(replace: String => String): Option[String] = {
    if (stored == null || !StoredComplexPrefix.pattern.matcher(stored).find()) {
      return None
    }
    val result = new StringBuilder(stored.length)
    var i = 0
    while (i < stored.length) {
      stored.charAt(i) match {
        case '"' =>
          val end = closingQuote(stored, i)
          // a prefix or an adjacent string belongs to a SQL string literal
          if (
            end < 0 || Character.isLetterOrDigit(stored.charAt(i - 1)) ||
            stored.startsWith("\"", end + 1)
          ) {
            return None
          }
          result.append(replace(unescape(stored.substring(i + 1, end))))
          i = end + 1
        case '\'' | '`' | '\\' => return None
        case c =>
          result.append(c)
          i += 1
      }
    }
    Some(result.toString)
  }

  private val StoredComplexPrefix = "^(ARRAY|MAP|STRUCT)\\(".r

  private object ComplexValue {

    def unapply(expression: Expression): Option[(String, Seq[Expression])] = expression match {
      case f: UnresolvedFunction if f.nameParts.size == 1 && !f.isDistinct && f.filter.isEmpty =>
        val name = f.nameParts.head.toUpperCase(Locale.ROOT)
        if (name == "ARRAY" || name == "MAP") Some((name, f.arguments)) else None
      // the parser has a rule of its own for STRUCT(...); fields are matched by position
      case s: CreateNamedStruct =>
        Some(
          (
            "STRUCT",
            s.valExprs.map {
              case a: Alias => a.child
              case e => e
            }))
      case _ => None
    }
  }

  private def toStoredLiteral(expression: Expression, sql: String): Option[String] =
    expression match {
      case l: Literal => Some(toStoredLiteral(l, sql))
      // written by toSqlString
      case Cast(Literal(bytes: Array[Byte], BinaryType), StringType, _, _) =>
        Some(quote(new String(bytes, StandardCharsets.UTF_8), '"'))
      case ComplexValue(name, children) =>
        val elements = children.map(toStoredLiteral(_, sql))
        if (elements.forall(_.isDefined)) Some(elements.flatten.mkString(s"$name(", ", ", ")"))
        else None
      case _ => None
    }

  private def toStoredLiteral(literal: Literal, sql: String): String =
    (literal.value, literal.dataType) match {
      case (null, _) => "null"
      case (s: UTF8String, _) => quote(s.toString, '"')
      case (d: Decimal, _) => d.toJavaBigDecimal.toPlainString
      // the suffix keeps the type when Spark reads the default back
      case (v, FloatType) => s"${v}F"
      case (v, DoubleType) => s"${v}D"
      case (v, BooleanType | ByteType | ShortType | IntegerType | LongType) => v.toString
      case (_, dataType) =>
        throw new UnsupportedOperationException(
          s"Unsupported default value `$sql`: a ${dataType.sql} literal is not supported in " +
            "ARRAY, MAP or STRUCT")
    }

  /**
   * Returns the index of the quote closing the one at `start`, or -1 if there is none or if the
   * string has an escape that is not needed, which SQL and the stored literal read differently.
   */
  private def closingQuote(stored: String, start: Int): Int = {
    var i = start + 1
    while (i < stored.length) {
      stored.charAt(i) match {
        case '"' => return i
        case '\\' if stored.startsWith("\\", i + 1) || stored.startsWith("\"", i + 1) => i += 2
        case '\\' => return -1
        case _ => i += 1
      }
    }
    -1
  }

  private def toSqlString(value: String): String = {
    if (!SQLConf.get.escapedStringLiterals) {
      quote(value, '\'')
    } else if (!value.contains("'") && !value.endsWith("\\")) {
      // backslashes are part of the value in this mode
      s"'$value'"
    } else {
      // no string literal can hold every value in this mode
      val hex = value.getBytes(StandardCharsets.UTF_8).map(b => f"${b & 0xff}%02X").mkString
      s"CAST(X'$hex' AS STRING)"
    }
  }

  private def quote(value: String, quote: Char): String = {
    val escaped = value.replace("\\", "\\\\").replace(quote.toString, "\\" + quote)
    s"$quote$escaped$quote"
  }

  private def unescape(value: String): String =
    value.replaceAll("(?s)\\\\(.)", "$1")
}
