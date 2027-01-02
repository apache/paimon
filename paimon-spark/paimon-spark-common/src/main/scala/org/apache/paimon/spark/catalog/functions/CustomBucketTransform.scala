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

package org.apache.paimon.spark.catalog.functions

import org.apache.paimon.bucket.{BucketFunctionFactory, StaticBucketFunctionFactory}
import org.apache.paimon.data.serializer.InternalRowSerializer
import org.apache.paimon.factories.FactoryException
import org.apache.paimon.shade.guava30.com.google.common.io.BaseEncoding
import org.apache.paimon.spark.{SparkInternalRowWrapper, SparkTypeUtils}
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.types.RowType

import org.apache.spark.sql.PaimonUtils.fieldReference
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.catalog.functions.{BoundFunction, ScalarFunction, UnboundFunction}
import org.apache.spark.sql.connector.expressions.{Expressions, Transform}
import org.apache.spark.sql.types.{DataType, IntegerType, StructType}

import javax.annotation.Nullable

import java.nio.charset.StandardCharsets

import scala.util.Try

/** A named transform for a single key with an immutable, reproducible bucket mapping. */
private[spark] object CustomBucketTransform {

  private val Prefix = "paimon_custom_bucket_"
  private val Name = (Prefix + "([1-9][0-9]*)_((?:[0-9a-f]{2})+)").r
  private val Hex = BaseEncoding.base16().lowerCase()

  private def lookup(provider: String): Option[StaticBucketFunctionFactory] = {
    try {
      BucketFunctionFactory.discover(provider) match {
        case factory: StaticBucketFunctionFactory => Some(factory)
        case _ => None
      }
    } catch {
      // Full scans can still read the files without loading the provider.
      case _: FactoryException => None
    }
  }

  def create(table: FileStoreTable, numBuckets: Int, key: String): Option[Transform] = {
    if (numBuckets <= 0 || !BucketFunction.supportsTable(table)) {
      return None
    }
    // Spark passes only the name and Spark key type to the catalog. Decline lossy conversions.
    val keyType = table.schema().logicalBucketKeyType().getTypeAt(0).nullable()
    if (SparkTypeUtils.toPaimonType(SparkTypeUtils.fromPaimonType(keyType)) != keyType) {
      return None
    }

    val provider = table.coreOptions().bucketFunctionProvider().get()
    lookup(provider).map {
      _ =>
        // Use the physical count from the selected splits, which may predate a rescale.
        val id = Hex.encode(provider.getBytes(StandardCharsets.UTF_8))
        Expressions.apply(s"$Prefix${numBuckets}_$id", fieldReference(key))
    }
  }

  @Nullable
  def load(name: String): UnboundFunction = name match {
    case Name(count, id) =>
      val provider = new String(Hex.decode(id), StandardCharsets.UTF_8)
      (for {
        numBuckets <- Try(count.toInt).toOption
        factory <- lookup(provider)
      } yield new CustomBucketFunction(name, numBuckets, factory)).orNull
    case _ => null
  }

  private class CustomBucketFunction(
      transformName: String,
      numBuckets: Int,
      factory: StaticBucketFunctionFactory)
    extends UnboundFunction {
    override def name(): String = transformName
    override def description(): String = transformName

    override def bind(inputType: StructType): BoundFunction = {
      if (inputType.length != 1) {
        throw new UnsupportedOperationException("Expected a single bucket key")
      }
      // Spark 4 can decide to shuffle the other side of a join even after binding this function.
      val keyType = SparkTypeUtils.toPaimonType(inputType.head.dataType).nullable()
      val bucket = factory.create(keyType)
      val serializer = new InternalRowSerializer(RowType.of(keyType))
      val row = new SparkInternalRowWrapper(inputType, 1)
      val count = numBuckets
      val functionName = transformName
      new ScalarFunction[Int] {
        override def name(): String = functionName
        override def inputTypes(): Array[DataType] = Array(inputType.head.dataType)
        override def resultType(): DataType = IntegerType
        override def isResultNullable(): Boolean = false
        override def canonicalName(): String =
          s"paimon.$functionName(${inputType.head.dataType.catalogString})"

        override def produceResult(input: InternalRow): Int =
          bucket.bucket(serializer.toBinaryRow(row.replace(input)), count)
      }
    }
  }
}
