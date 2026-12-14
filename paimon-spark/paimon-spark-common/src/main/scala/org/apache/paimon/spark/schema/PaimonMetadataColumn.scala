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

package org.apache.paimon.spark.schema

import org.apache.paimon.spark.{PostponeMergeOnRead, SparkTypeUtils}
import org.apache.paimon.table.{BucketMode, FileStoreTable, SpecialFields, Table}
import org.apache.paimon.types.DataField
import org.apache.paimon.types.DataTypeRoot.CHAR

import org.apache.spark.sql.Column
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.types.{DataType, FloatType, IntegerType, LongType, StringType, StructField, StructType}

import scala.collection.JavaConverters._

case class PaimonMetadataColumn(
    id: Int,
    override val name: String,
    override val dataType: DataType,
    preserveOnDelete: Boolean = true,
    preserveOnUpdate: Boolean = true,
    preserveOnReinsert: Boolean = false,
    nullable: Boolean = true,
    allowMixedCharKeyRows: Boolean = false)
  extends PaimonMetadataColumnBase {

  // Only affects the Spark `MetadataColumn` capability (thus the relation's metadata output and
  // the delta row ID nullability check). `toStructField` / `toAttribute` stay nullable: V1
  // commands project these columns through outer joins where the target side can be null, e.g.
  // the not-matched rows of MERGE INTO.
  override def isNullable: Boolean = nullable

  def toPaimonDataField: DataField = {
    new DataField(id, name, SparkTypeUtils.toPaimonType(dataType));
  }

  def toStructField: StructField = {
    StructField(name, dataType);
  }

  def toAttribute: AttributeReference = {
    AttributeReference(name, dataType)()
  }
}

object PaimonMetadataColumn {

  val ROW_INDEX_COLUMN = "__paimon_row_index"
  val FILE_PATH_COLUMN = "__paimon_file_path"
  val PARTITION_COLUMN = "__paimon_partition"
  val BUCKET_COLUMN = "__paimon_bucket"
  val CHAR_KEY_BUCKET_COLUMN = "__paimon_char_key_bucket"
  val ROW_ID_COLUMN: String = SpecialFields.ROW_ID.name()
  val SEQUENCE_NUMBER_COLUMN: String = SpecialFields.SEQUENCE_NUMBER.name()
  val SEARCH_SCORE_COLUMN: String = "__paimon_search_score"

  val PATH_AND_INDEX_META_COLUMNS: Seq[String] = Seq(FILE_PATH_COLUMN, ROW_INDEX_COLUMN)
  val PARTITION_AND_BUCKET_META_COLUMNS: Seq[String] = Seq(PARTITION_COLUMN, BUCKET_COLUMN)
  val ROW_TRACKING_META_COLUMNS: Seq[String] = Seq(ROW_ID_COLUMN, SEQUENCE_NUMBER_COLUMN)
  val VECTOR_SEARCH_META_COLUMN_NAMES: Seq[String] = Seq(ROW_ID_COLUMN, SEARCH_SCORE_COLUMN)

  val SUPPORTED_METADATA_COLUMNS: Seq[String] = Seq(
    ROW_INDEX_COLUMN,
    FILE_PATH_COLUMN,
    PARTITION_COLUMN,
    BUCKET_COLUMN,
    CHAR_KEY_BUCKET_COLUMN,
    ROW_ID_COLUMN,
    SEQUENCE_NUMBER_COLUMN,
    SEARCH_SCORE_COLUMN
  )

  val ROW_INDEX: PaimonMetadataColumn =
    PaimonMetadataColumn(Int.MaxValue - 100, ROW_INDEX_COLUMN, LongType)
  val FILE_PATH: PaimonMetadataColumn =
    PaimonMetadataColumn(Int.MaxValue - 101, FILE_PATH_COLUMN, StringType)
  val PARTITION: DataType => PaimonMetadataColumn = (dt: DataType) => {
    PaimonMetadataColumn(Int.MaxValue - 102, PARTITION_COLUMN, dt)
  }
  val BUCKET: PaimonMetadataColumn =
    PaimonMetadataColumn(Int.MaxValue - 103, BUCKET_COLUMN, IntegerType)
  val CHAR_KEY_BUCKET: PaimonMetadataColumn =
    PaimonMetadataColumn(
      Int.MaxValue - 107,
      CHAR_KEY_BUCKET_COLUMN,
      new StructType().add("bucket", IntegerType).add("totalBuckets", IntegerType))
  val ROW_ID: PaimonMetadataColumn =
    PaimonMetadataColumn(Int.MaxValue - 104, ROW_ID_COLUMN, LongType)
  val SEQUENCE_NUMBER: PaimonMetadataColumn =
    PaimonMetadataColumn(
      Int.MaxValue - 105,
      SEQUENCE_NUMBER_COLUMN,
      LongType,
      preserveOnUpdate = false)
  val SEARCH_SCORE: PaimonMetadataColumn =
    PaimonMetadataColumn(Integer.MAX_VALUE - 106, SEARCH_SCORE_COLUMN, FloatType)

  val VECTOR_SEARCH_META_COLUMNS: Seq[PaimonMetadataColumn] = Seq(ROW_ID, SEARCH_SCORE)

  def dvMetaCols: Seq[PaimonMetadataColumn] = Seq(FILE_PATH, ROW_INDEX)

  def get(metadataColumn: String, partitionType: StructType): PaimonMetadataColumn = {
    metadataColumn match {
      case ROW_INDEX_COLUMN => ROW_INDEX
      case FILE_PATH_COLUMN => FILE_PATH
      case PARTITION_COLUMN => PARTITION(partitionType)
      case BUCKET_COLUMN => BUCKET
      case ROW_ID_COLUMN => ROW_ID
      case SEQUENCE_NUMBER_COLUMN => SEQUENCE_NUMBER
      case SEARCH_SCORE_COLUMN => SEARCH_SCORE
      case _ =>
        throw new IllegalArgumentException(s"$metadataColumn metadata column is not supported.")
    }
  }

  private[spark] def charKeyBucketColumn(table: Table): PaimonMetadataColumn = {
    val fields = table.rowType().getFieldNames.asScala
    val name = Iterator
      .iterate(CHAR_KEY_BUCKET_COLUMN)(_ + "_")
      .find(candidate => !fields.exists(_.equalsIgnoreCase(candidate)))
      .get
    val canVerifyBucket = table match {
      case fileStore: FileStoreTable =>
        fileStore.bucketMode() == BucketMode.HASH_FIXED ||
        fileStore.bucketMode() == BucketMode.POSTPONE_MODE
      case _ => false
    }
    CHAR_KEY_BUCKET.copy(name = name, allowMixedCharKeyRows = canVerifyBucket)
  }

  /** Whether every file `table` writes keeps the exact bytes of a CHAR key, as Parquet and Avro. */
  private[spark] def writesExactCharKeys(table: FileStoreTable): Boolean = {
    val options = table.coreOptions()
    val exact = Set("parquet", "avro")
    !PostponeMergeOnRead.usesCustomSource(table) &&
    exact.contains(options.formatType()) &&
    options.fileFormatPerLevel().values().asScala.forall(exact.contains)
  }

  def charPrimaryKeysForWriteback(table: FileStoreTable): Set[String] = {
    val charKeys = table
      .schema()
      .logicalPrimaryKeysType()
      .getFields
      .asScala
      .filter(_.`type`().getTypeRoot == CHAR)
      .map(_.name())
      .toSet
    // The custom postpone reader cannot expose the split metadata needed to verify a data key.
    // Partition values retain their exact spelling in metadata.
    if (
      PostponeMergeOnRead.usesCustomSource(table) &&
      !table.partitionKeys().asScala.exists(charKeys.contains)
    ) {
      Set.empty
    } else {
      charKeys
    }
  }
}
