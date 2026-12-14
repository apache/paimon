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

package org.apache.paimon.spark.commands

import org.apache.paimon.CoreOptions
import org.apache.paimon.CoreOptions.BucketFunctionType
import org.apache.paimon.bucket.BucketFunction
import org.apache.paimon.data.BinaryRow
import org.apache.paimon.data.serializer.InternalRowSerializer
import org.apache.paimon.spark.{SparkInternalRowWrapper, SparkTypeUtils}
import org.apache.paimon.spark.catalog.functions.PaimonFunctions
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.sink.RowPartitionKeyExtractor
import org.apache.paimon.types.RowType
import org.apache.paimon.utils.{Int2ShortHashMap, IntIterator}

import org.apache.spark.sql.catalyst.{FunctionIdentifier, InternalRow => SparkInternalRow}
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry.FunctionBuilder
import org.apache.spark.sql.catalyst.analysis.FunctionRegistryBase
import org.apache.spark.sql.catalyst.expressions.{Expression, ExpressionInfo, GenericInternalRow, Literal, SpecificInternalRow}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.connector.catalog.functions.ScalarFunction
import org.apache.spark.sql.types.{BooleanType, DataType, IntegerType, StructField, StructType}
import org.apache.spark.unsafe.types.UTF8String

/**
 * The reason for adding it is that the current spark_catalog cannot access v2 functions, which
 * results in the inability to recognize the `bucket()` function in write, see
 * https://github.com/apache/spark/pull/50495, once it is fixed, remove this function.
 *
 * @param _children
 *   arg0: bucket function type, arg1: bucket number, arg2..argn bucket key
 */
case class FixedBucketExpression(_children: Seq[Expression])
  extends Expression
  with CodegenFallback {

  val function: ScalarFunction[Int] = {
    val funcType = _children.head.asInstanceOf[Literal].value.asInstanceOf[UTF8String].toString
    val inputType = StructType(_children.tail.zipWithIndex.map {
      case (exp, pos) => StructField(s"_$pos", exp.dataType, exp.nullable)
    })

    PaimonFunctions
      .load(PaimonFunctions.bucketFunctionName(BucketFunctionType.of(funcType)))
      .bind(inputType)
      .asInstanceOf[ScalarFunction[Int]]
  }

  private lazy val reusedRow = new SpecificInternalRow(function.inputTypes())

  override def nullable: Boolean = function.isResultNullable

  override def eval(input: SparkInternalRow): Int = {
    // skip the head
    var i = 1
    while (i < children.length) {
      val expr = children(i)
      reusedRow.update(i - 1, expr.eval(input))
      i += 1
    }

    function.produceResult(reusedRow)
  }

  override def dataType: DataType = function.resultType()

  override def children: Seq[Expression] = _children

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): Expression = {
    copy(_children = newChildren)
  }

  override def canEqual(that: Any): Boolean = false
}

/** Hashes the stored key using the table's declared bucket key types and configuration. */
private[spark] case class StoredKeyBucket(
    keys: Seq[Expression],
    bucketCount: Expression,
    keyType: RowType,
    options: CoreOptions)
  extends Expression
  with CodegenFallback {

  @transient private lazy val function = BucketFunction.create(options, keyType)
  @transient private lazy val serializer = new InternalRowSerializer(keyType)
  @transient private lazy val sparkRow = new SpecificInternalRow(keys.map(_.dataType))
  @transient private lazy val paimonRow =
    new SparkInternalRowWrapper(SparkTypeUtils.fromPaimonRowType(keyType), keys.size)

  override def children: Seq[Expression] = bucketCount +: keys

  override def nullable: Boolean = true

  override def dataType: DataType = IntegerType

  override def eval(input: SparkInternalRow): Any = {
    bucketCount.eval(input) match {
      case count: Int if count > 0 =>
        keys.zipWithIndex.foreach { case (key, index) => sparkRow.update(index, key.eval(input)) }
        function.bucket(serializer.toBinaryRow(paimonRow.replace(sparkRow)), count)
      case _ => null
    }
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression =
    copy(keys = newChildren.tail, bucketCount = newChildren.head)
}

/**
 * Returns whether the stored key's hash is in the dynamic hash index of the given bucket. The
 * bucket assigner routes a hash to the bucket whose index contains it.
 */
private[spark] case class StoredKeyInBucketIndex(
    bucket: Expression,
    fields: Seq[Expression],
    positions: Seq[Int],
    table: FileStoreTable)
  extends Expression
  with CodegenFallback {

  @transient private lazy val rowType = table.schema().logicalRowType()
  @transient private lazy val extractor = new RowPartitionKeyExtractor(table.schema())
  @transient private lazy val sparkRow = new GenericInternalRow(rowType.getFieldCount)
  @transient private lazy val paimonRow =
    new SparkInternalRowWrapper(SparkTypeUtils.fromPaimonRowType(rowType), rowType.getFieldCount)
  @transient private lazy val indexFileHandler = table.store().newIndexFileHandler()
  @transient private lazy val snapshot = Option(table.snapshotManager().latestSnapshot())
  @transient private lazy val indexes =
    new java.util.HashMap[(BinaryRow, Int), Int2ShortHashMap]()

  override def children: Seq[Expression] = bucket +: fields

  override def nullable: Boolean = true

  override def dataType: DataType = BooleanType

  override def eval(input: SparkInternalRow): Any = bucket.eval(input) match {
    case bucketId: Int =>
      fields.zip(positions).foreach {
        case (field, position) => sparkRow.update(position, field.eval(input))
      }
      val row = paimonRow.replace(sparkRow)
      val partition = extractor.partition(row)
      val hashes = Option(indexes.get((partition, bucketId))).getOrElse {
        val loaded = loadHashes(partition, bucketId)
        indexes.put((partition.copy(), bucketId), loaded)
        loaded
      }
      Boolean.box(hashes.containsKey(extractor.trimmedPrimaryKey(row).hashCode()))
    case _ => null
  }

  private def loadHashes(partition: BinaryRow, bucketId: Int): Int2ShortHashMap = {
    val hashes = Int2ShortHashMap.builder()
    snapshot
      .flatMap(s => Option(indexFileHandler.scanHashIndex(s, partition, bucketId).orElse(null)))
      .foreach {
        file =>
          val iterator = indexFileHandler.hashIndex(partition, bucketId).read(file)
          try {
            IntIterator.toInts(iterator).foreach(hash => hashes.put(hash, bucketId.toShort))
          } finally {
            iterator.close()
          }
      }
    hashes.build()
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression =
    copy(bucket = newChildren.head, fields = newChildren.tail)
}

object BucketExpression {

  val FIXED_BUCKET = "fixed_bucket"
  val supportedFnNames: Seq[String] = Seq(FIXED_BUCKET)

  private type FunctionDescription = (FunctionIdentifier, ExpressionInfo, FunctionBuilder)

  def getFunctionInjection(fnName: String): FunctionDescription = {
    val (info, builder) = fnName match {
      case FIXED_BUCKET =>
        FunctionRegistryBase.build[FixedBucketExpression](fnName, since = None)
      case _ =>
        throw new Exception(s"Function $fnName isn't a supported scalar function.")
    }
    val ident = FunctionIdentifier(fnName)
    (ident, info, builder)
  }

  def quote(columnName: String): String = s"`${columnName.replace("`", "``")}`"
}
