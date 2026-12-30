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

import org.apache.paimon.Snapshot
import org.apache.paimon.bucket.BucketFunction
import org.apache.paimon.data.{BinaryString, GenericRow, InternalRow => PaimonInternalRow, JoinedRow}
import org.apache.paimon.data.serializer.InternalRowSerializer
import org.apache.paimon.fs.Path
import org.apache.paimon.io.{DataFileMeta, DataFilePathFactory}
import org.apache.paimon.reader.{FileRecordIterator, RecordReader, ScoreRecordIterator, ScoreRecordReader}
import org.apache.paimon.spark.schema.PaimonMetadataColumn
import org.apache.paimon.spark.schema.PaimonMetadataColumn.{PATH_AND_INDEX_META_COLUMNS, VECTOR_SEARCH_META_COLUMN_NAMES}
import org.apache.paimon.table.{BucketMode, FallbackReadFileStoreTable, FileStoreTable}
import org.apache.paimon.table.source.{ChainSplit, DataSplit, Split, Splits}
import org.apache.paimon.types.{RowKind, RowType}
import org.apache.paimon.utils.{CloseableIterator, IntHashSet, Preconditions, ProjectedRow}

import org.apache.spark.sql.PaimonUtils

import java.io.{EOFException, FileNotFoundException, IOException}
import java.util.concurrent.TimeUnit.NANOSECONDS

import scala.collection.JavaConverters._

case class PaimonRecordReaderIterator(
    reader: RecordReader[PaimonInternalRow],
    metadataColumns: Seq[PaimonMetadataColumn],
    split: Split,
    readType: RowType = null,
    charKeyVerifyTable: Option[FileStoreTable] = None,
    scoredBatches: Boolean = false)
  extends CloseableIterator[PaimonInternalRow] {

  private val partitionRow = metadataColumns
    .find(_.name == PaimonMetadataColumn.PARTITION_COLUMN)
    .map {
      column =>
        require(readType != null, "Partition metadata requires a read type")
        val fields = column.toPaimonDataField.`type`().asInstanceOf[RowType].getFieldNames
        ProjectedRow.from(readType.getFieldIndices(fields))
    }

  private lazy val bucketMetadata =
    if (metadataColumns.exists(_.name == PaimonMetadataColumn.BUCKET_COLUMN)) {
      // Inspect the underlying split only for metadata. The reader still receives the original
      // split so fallback routing and query authorization are preserved.
      Some(Splits.underlying(split) match {
        case dataSplit: DataSplit => dataSplit.bucket()
        case chainSplit: ChainSplit => chainSplit.bucket()
        case _ =>
          throw new RuntimeException(
            "There need be DataSplit or ChainSplit when bucket metadata is required")
      })
    } else {
      None
    }

  private val needMetadata = metadataColumns.nonEmpty
  private lazy val charKeyTargetTable: Option[FileStoreTable] =
    charKeyVerifyTable.map {
      case fallback: FallbackReadFileStoreTable => fallback.tableForSplit(split)
      case other => other
    }
  private lazy val allowMixedCharKeyRows: Boolean =
    charKeyTargetTable.exists {
      fileStore =>
        val mode = fileStore.bucketMode()
        mode == BucketMode.HASH_FIXED ||
        mode == BucketMode.POSTPONE_MODE ||
        mode == BucketMode.HASH_DYNAMIC
    }
  private lazy val (charKeyFiles, charKeyBucket) = {
    Splits.underlying(split) match {
      case dataSplit: DataSplit =>
        (dataSplit.dataFiles().asScala, Int.box(dataSplit.bucket()))
      case chainSplit: ChainSplit =>
        (chainSplit.dataFiles().asScala, Int.box(chainSplit.bucket()))
      case _ => (Seq.empty[DataFileMeta], null)
    }
  }
  private lazy val charKeyPreservingFiles =
    charKeyFiles.iterator.map(_.fileName()).filter(DataFilePathFactory.preservesCharKeyBytes).toSet
  private lazy val allCharKeysPreserved =
    charKeyFiles.forall(file => charKeyPreservingFiles.contains(file.fileName()))
  private lazy val rawPathsPreservingCharKeys: Set[Path] = Splits.underlying(split) match {
    case dataSplit: DataSplit =>
      dataSplit
        .dataFiles()
        .asScala
        .groupBy {
          file =>
            if (file.externalPath().isPresent) new Path(file.externalPath().get())
            else new Path(dataSplit.bucketPath(), file.fileName())
        }
        .iterator
        .collect {
          case (path, files) if files.forall(f => charKeyPreservingFiles.contains(f.fileName())) =>
            path
        }
        .toSet
    case _ => Set.empty
  }
  // Compaction may have moved a legacy ORC key to Parquet after dropping its trailing spaces.
  // Require the caller to check that a preserved file key still maps to the original bucket.
  private lazy val useRowKeyProvenance = allowMixedCharKeyRows && !allCharKeysPreserved &&
    charKeyPreservingFiles.nonEmpty &&
    Option(Splits.authResult(split)).forall(_.extractColumnMasking().isEmpty)
  private lazy val fixedBucketVerifier
      : Option[(ProjectedRow, InternalRowSerializer, BucketFunction, Int, Int)] =
    charKeyTargetTable.flatMap {
      fileStore =>
        val mode = fileStore.bucketMode()
        if (mode == BucketMode.HASH_FIXED || mode == BucketMode.POSTPONE_MODE) {
          val (splitBucket, totalBuckets) = Splits.underlying(split) match {
            case dataSplit: DataSplit =>
              val total =
                if (dataSplit.totalBuckets() != null) dataSplit.totalBuckets().intValue()
                else if (mode == BucketMode.HASH_FIXED) fileStore.coreOptions().bucket()
                else -1
              (dataSplit.bucket(), total)
            case chainSplit: ChainSplit if mode == BucketMode.HASH_FIXED =>
              (chainSplit.bucket(), fileStore.coreOptions().bucket())
            case _ => (-1, -1)
          }
          val schema = fileStore.schema()
          val bucketKeys = schema.bucketKeys()
          val keyType = schema.logicalBucketKeyType()
          if (
            splitBucket >= 0 && totalBuckets > 0 && readType != null &&
            bucketKeys.asScala.forall(readType.containsField)
          ) {
            val indices = readType.getFieldIndices(bucketKeys)
            val compatible = indices.indices.forall {
              i => readType.getTypeAt(indices(i)).equalsIgnoreNullable(keyType.getTypeAt(i))
            }
            if (compatible) {
              Some(
                (
                  ProjectedRow.from(indices),
                  new InternalRowSerializer(keyType),
                  BucketFunction.create(fileStore.coreOptions(), keyType),
                  splitBucket,
                  totalBuckets))
            } else {
              None
            }
          } else {
            None
          }
        } else {
          None
        }
    }
  private lazy val dynamicBucketKeyProjector: Option[(ProjectedRow, InternalRowSerializer)] =
    charKeyTargetTable.flatMap {
      fileStore =>
        if (fileStore.bucketMode() == BucketMode.HASH_DYNAMIC && readType != null) {
          val schema = fileStore.schema()
          val trimmedKeys = schema.trimmedPrimaryKeys()
          val keyType = schema.logicalTrimmedPrimaryKeysType()
          if (trimmedKeys.asScala.forall(readType.containsField)) {
            val indices = readType.getFieldIndices(trimmedKeys)
            val compatible = indices.indices.forall {
              i => readType.getTypeAt(indices(i)).equalsIgnoreNullable(keyType.getTypeAt(i))
            }
            if (compatible) {
              Some((ProjectedRow.from(indices), new InternalRowSerializer(keyType)))
            } else {
              None
            }
          } else {
            None
          }
        } else {
          None
        }
    }
  private var dynamicBucketHashesLoaded = false
  private var dynamicBucketHashes: IntHashSet = _

  private def bucketMatchesCharKey(dataRow: PaimonInternalRow): Boolean = {
    charKeyTargetTable match {
      case None => false
      case Some(fileStore) =>
        fileStore.bucketMode() match {
          case BucketMode.HASH_FIXED | BucketMode.POSTPONE_MODE =>
            fixedBucketVerifier.exists {
              case (projected, serializer, bucketFunction, splitBucket, totalBuckets) =>
                val key = serializer.toBinaryRow(projected.replaceRow(dataRow))
                // Bucket key extractors hash keys with RowKind.INSERT (header byte 0x00),
                // whereas MergeFileSplitRead rows from UPDATE/MERGE carry RowKind.UPDATE_AFTER.
                key.setRowKind(RowKind.INSERT)
                bucketFunction.bucket(key, totalBuckets) == splitBucket
            }
          case BucketMode.HASH_DYNAMIC =>
            inDynamicBucketIndex(fileStore, dataRow)
          case _ =>
            true
        }
    }
  }

  private def inDynamicBucketIndex(
      fileStore: FileStoreTable,
      dataRow: PaimonInternalRow): Boolean = {
    dynamicBucketKeyProjector match {
      case None => false
      case Some((projected, serializer)) =>
        if (!dynamicBucketHashesLoaded) {
          dynamicBucketHashesLoaded = true
          dynamicBucketHashes = loadDynamicBucketHashes(fileStore)
        }
        if (dynamicBucketHashes == null || dynamicBucketHashes.size() == 0) {
          false
        } else {
          val key = serializer.toBinaryRow(projected.replaceRow(dataRow))
          // RowPartitionKeyExtractor hashes keys with RowKind.INSERT (header byte 0x00),
          // whereas MergeFileSplitRead rows from UPDATE/MERGE carry RowKind.UPDATE_AFTER.
          key.setRowKind(RowKind.INSERT)
          dynamicBucketHashes.contains(key.hashCode())
        }
    }
  }

  private def resolveSnapshot(fileStore: FileStoreTable, snapshotId: Long): Snapshot = {
    val snapshotManager = fileStore.snapshotManager()
    if (snapshotId <= 0) {
      snapshotManager.latestSnapshot()
    } else {
      try {
        snapshotManager.tryGetSnapshot(snapshotId)
      } catch {
        case _: FileNotFoundException =>
          val tagManager = fileStore.tagManager()
          val scanTag = Option(fileStore.coreOptions().scanTagName())
            .filter(_.trim.nonEmpty)
            .flatMap(name => Option(tagManager.get(name).orElse(null)).map(_.trimToSnapshot()))
            .filter(_.id() == snapshotId)
          scanTag
            .orElse(tagManager.taggedSnapshots().asScala.find(_.id() == snapshotId))
            .orNull
      }
    }
  }

  private def loadDynamicBucketHashes(fileStore: FileStoreTable): IntHashSet = {
    // Check each dynamic bucket during its own split scan so only one bucket's hash index is
    // retained at a time and released as soon as the split finishes.
    Splits.underlying(split) match {
      case dataSplit: DataSplit =>
        val snapshot = resolveSnapshot(fileStore, dataSplit.snapshotId())
        if (snapshot == null) {
          new IntHashSet()
        } else {
          val indexFileHandler = fileStore.store().newIndexFileHandler()
          val indexFile =
            indexFileHandler.scanHashIndex(snapshot, dataSplit.partition(), dataSplit.bucket())
          if (!indexFile.isPresent) {
            new IntHashSet()
          } else {
            val meta = indexFile.get()
            val expected = Math.min(meta.rowCount(), Int.MaxValue.toLong).toInt
            val hashes = new IntHashSet(Math.max(expected, 16))
            val iterator =
              indexFileHandler.hashIndex(dataSplit.partition(), dataSplit.bucket()).read(meta)
            try {
              var done = false
              while (!done) {
                try {
                  hashes.add(iterator.next())
                } catch {
                  case _: EOFException => done = true
                }
              }
            } finally {
              iterator.close()
            }
            hashes
          }
        }
      case _ => new IntHashSet()
    }
  }

  private val needPathAndIndexMetadata =
    metadataColumns.exists(c => PATH_AND_INDEX_META_COLUMNS.contains(c.name))
  private val needVectorSearchMetadata =
    (scoredBatches || reader.isInstanceOf[ScoreRecordReader[_]]) &&
      metadataColumns.exists(c => VECTOR_SEARCH_META_COLUMN_NAMES.contains(c.name))

  Preconditions.checkArgument(
    !needVectorSearchMetadata ||
      metadataColumns.forall(c => VECTOR_SEARCH_META_COLUMN_NAMES.contains(c.name)))

  private val metadataRow: GenericRow =
    GenericRow.of(Array.fill(metadataColumns.size)(null.asInstanceOf[AnyRef]): _*)
  private val joinedRow: JoinedRow = JoinedRow.join(null, metadataRow)

  private var lastFilePath: Path = _
  private var batchPreservedCharKeys = false
  // Initialize before readBatch() so the first batch's elapsed time is not reset to zero.
  private var readBatchTimeNs: Long = 0L
  private var currentIterator: RecordReader.RecordIterator[PaimonInternalRow] = readBatch()
  private var advanced = false
  private var currentResult: PaimonInternalRow = _

  override def hasNext: Boolean = {
    if (currentIterator == null) {
      false
    } else {
      advanceIfNeeded()
      currentResult != null
    }
  }

  override def next(): PaimonInternalRow = {
    if (!hasNext) {
      null
    } else {
      advanced = false
      currentResult
    }
  }

  override def close(): Unit = {
    try {
      if (currentIterator != null) {
        currentIterator.releaseBatch()
        currentResult = null
      }
    } finally {
      dynamicBucketHashes = null
      reader.close()
      PaimonUtils.unsetInputFileName()
    }
  }

  private def readBatch(): RecordReader.RecordIterator[PaimonInternalRow] = {
    val startTimeNs = System.nanoTime()

    val iter = reader.readBatch()
    batchPreservedCharKeys = false
    iter match {
      case fileRecordIterator: FileRecordIterator[_] =>
        batchPreservedCharKeys = useRowKeyProvenance &&
          rawPathsPreservingCharKeys.contains(fileRecordIterator.filePath())
        if (lastFilePath != fileRecordIterator.filePath()) {
          PaimonUtils.setInputFileName(fileRecordIterator.filePath().toString)
          lastFilePath = fileRecordIterator.filePath()
        }
      case i =>
        if (i != null && needPathAndIndexMetadata) {
          throw new RuntimeException(
            "There need be FileRecordIterator when metadata columns are required. " +
              "Only append table or deletion vector table support querying metadata columns.")
        }
    }
    readBatchTimeNs += System.nanoTime() - startTimeNs
    iter
  }

  def readBatchTimeMs: Long = {
    NANOSECONDS.toMillis(readBatchTimeNs)
  }

  private def advanceIfNeeded(): Unit = {
    if (!advanced) {
      advanced = true
      try {
        var stop = false
        while (!stop) {
          val dataRow = currentIterator.next()
          if (dataRow != null) {
            if (needVectorSearchMetadata) {
              currentIterator match {
                case scores: ScoreRecordIterator[_] =>
                  updateScoreMetadata(scores)
                case _ =>
                  throw new IllegalStateException("Vector search metadata requires a scored batch.")
              }
              currentResult = joinedRow.replace(dataRow, metadataRow)
            } else if (needMetadata) {
              updateMetadataRow(currentIterator, dataRow)
              currentResult = joinedRow.replace(dataRow, metadataRow)
            } else {
              currentResult = dataRow
            }
          } else {
            currentResult = null
          }

          if (currentResult != null) {
            stop = true
          } else {
            currentIterator.releaseBatch()
            currentIterator = null
            currentIterator = readBatch()
            if (currentIterator == null) {
              stop = true
            }
          }
        }
      } catch {
        case e: IOException =>
          throw new RuntimeException(e)
      }
    }
  }

  private def updateMetadataRow(
      iterator: RecordReader.RecordIterator[PaimonInternalRow],
      dataRow: PaimonInternalRow): Unit = {
    metadataColumns.zipWithIndex.foreach {
      case (metadataColumn, index) =>
        metadataColumn.name match {
          case PaimonMetadataColumn.ROW_INDEX_COLUMN =>
            metadataRow.setField(
              index,
              iterator.asInstanceOf[FileRecordIterator[PaimonInternalRow]].returnedPosition())
          case PaimonMetadataColumn.FILE_PATH_COLUMN =>
            metadataRow.setField(index, BinaryString.fromString(lastFilePath.toString))
          case PaimonMetadataColumn.PARTITION_COLUMN =>
            // Core has already applied chain logical partitions, row filters and column masks.
            metadataRow.setField(index, partitionRow.get.replaceRow(dataRow))
          case PaimonMetadataColumn.BUCKET_COLUMN =>
            metadataRow.setField(index, bucketMetadata.get)
          case _ if metadataColumn.id == PaimonMetadataColumn.CHAR_KEY_BUCKET.id =>
            val preserved = allCharKeysPreserved || (useRowKeyProvenance &&
              (batchPreservedCharKeys || iterator.lastRecordPreservedCharKeyBytes()))
            val valid = preserved && bucketMatchesCharKey(dataRow)
            metadataRow.setField(index, if (valid) charKeyBucket else null)
        }
    }
  }

  private def updateScoreMetadata(fileRecordIterator: ScoreRecordIterator[_]): Unit = {
    metadataColumns.zipWithIndex.foreach {
      case (metadataColumn, index) =>
        metadataColumn.name match {
          case PaimonMetadataColumn.ROW_ID_COLUMN =>
            metadataRow.setField(index, fileRecordIterator.returnedRowId())
          case PaimonMetadataColumn.SEARCH_SCORE_COLUMN =>
            metadataRow.setField(index, fileRecordIterator.returnedScore())
        }
    }
  }
}
