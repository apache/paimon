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

import org.apache.paimon.Snapshot
import org.apache.paimon.schema.TableSchema
import org.apache.paimon.spark.SparkTable
import org.apache.paimon.spark.catalyst.analysis.{PaimonRelation, PaimonUpdateAction}
import org.apache.paimon.spark.schema.{PaimonMetadataColumn, SparkSystemColumns}
import org.apache.paimon.spark.schema.PaimonMetadataColumn._
import org.apache.paimon.spark.util.{EncoderUtils, OptionUtils, SparkRowUtils}
import org.apache.paimon.table.{FileStoreTable, SpecialFields}
import org.apache.paimon.table.sink.CommitMessage
import org.apache.paimon.types.RowKind

import org.apache.spark.sql.{Dataset, Row, SparkSession}
import org.apache.spark.sql.PaimonUtils._
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, BasePredicate, Expression, IsNull, Literal, UnsafeProjection}
import org.apache.spark.sql.catalyst.expressions.Literal.TrueLiteral
import org.apache.spark.sql.catalyst.expressions.codegen.GeneratePredicate
import org.apache.spark.sql.catalyst.plans.FullOuter
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.functions.{col, lit, monotonically_increasing_id, sum}
import org.apache.spark.sql.types.{ByteType, StructField, StructType}

import scala.collection.JavaConverters._
import scala.collection.mutable

/** Command for Merge Into. */
case class MergeIntoPaimonTable(
    v2Table: SparkTable,
    targetTable: LogicalPlan,
    sourceTable: LogicalPlan,
    mergeCondition: Expression,
    matchedActions: Seq[MergeAction],
    notMatchedActions: Seq[MergeAction],
    notMatchedBySourceActions: Seq[MergeAction],
    targetDeleteOutput: Seq[Expression] = Nil,
    expectedBaseSchema: Option[TableSchema] = None)
  extends PaimonRowLevelCommand {

  import MergeIntoPaimonTable._

  override val table: FileStoreTable = v2Table.getTable.asInstanceOf[FileStoreTable]

  lazy val relation: DataSourceV2Relation = PaimonRelation.getPaimonRelation(targetTable)

  /**
   * The target-only part of the merge condition, used to prune the target table before the join.
   *
   * Pruning is only sound when the merge has no `WHEN NOT MATCHED BY SOURCE` action. A target row
   * that fails the target-only condition can never satisfy the whole merge condition, so it can
   * never be matched — dropping it therefore cannot change the outcome of the `WHEN MATCHED` and
   * `WHEN NOT MATCHED` actions. Those very rows are, however, exactly the population that
   * `WHEN NOT MATCHED BY SOURCE` is defined over, so pruning them would silently skip the actions
   * that should apply to them. Disable the pruning in that case.
   */
  private lazy val (targetOnlyCondition, filteredTargetPlan): (Option[Expression], LogicalPlan) = {
    val filtersOnlyTarget = if (notMatchedBySourceActions.isEmpty) {
      getExpressionOnlyRelated(mergeCondition, targetTable)
    } else {
      None
    }
    (
      filtersOnlyTarget,
      filtersOnlyTarget
        .map(Filter.apply(_, targetTable))
        .getOrElse(targetTable))
  }

  override def run(sparkSession: SparkSession): Seq[Row] = {
    // Avoid that more than one source rows match the same target row.
    checkMatchRationality(sparkSession)
    val (commitMessages, mergeWriter) = if (withPrimaryKeys) {
      performMergeForPkTable(sparkSession)
    } else {
      val writeTable = SchemaEvolutionHelper.commitEvolvedSchemaAtExecution(
        table,
        relation,
        sparkSession,
        expectedBaseSchema)
      val mergeWriter = createWriter(writeTable)
      (performMergeForNonPkTable(sparkSession, mergeWriter), mergeWriter)
    }
    mergeWriter.commit(commitMessages, Snapshot.Operation.MERGE)
    Seq.empty[Row]
  }

  private def performMergeForPkTable(
      sparkSession: SparkSession): (Seq[CommitMessage], PaimonSparkWriter) = {
    val rows = constructChangedRows(
      sparkSession,
      createDataset(sparkSession, filteredTargetPlan),
      remainDeletedRow = true,
      pruneJoinColumns = true)
    val charKeys =
      if (targetDeleteOutput.isEmpty) Set.empty[String] else charPrimaryKeysForWriteback(table)
    val dataKeyGuard = charKeys.exists(key => !table.partitionKeys().contains(key))
    val primaryKeys =
      if (targetDeleteOutput.isEmpty) Set.empty[String] else table.primaryKeys().asScala.toSet
    val needsCharKeyCheck = (matchedActions ++ notMatchedBySourceActions).exists {
      case PaimonUpdateAction(_, assignments) =>
        dataKeyGuard || assignments.exists {
          case Assignment(key: Attribute, value) =>
            primaryKeys.contains(key.name) && !key.semanticEquals(value)
          case _ => false
        }
      case _: DeleteAction => dataKeyGuard
      case _ => false
    }
    val guardBeforeEvolution =
      needsCharKeyCheck &&
        OptionUtils.writeMergeSchemaEnabled() &&
        expectedBaseSchema.isDefined
    if (guardBeforeEvolution) {
      // Evaluating the action projection can reject a row whose stored key cannot be preserved.
      // Materialize this exact write input before publishing the evolved schema.
      rows.persist()
    }
    try {
      if (guardBeforeEvolution) {
        rows.count()
      }
      val writeTable = SchemaEvolutionHelper.commitEvolvedSchemaAtExecution(
        table,
        relation,
        sparkSession,
        expectedBaseSchema)
      val mergeWriter = createWriter(writeTable)
      (mergeWriter.write(rows), mergeWriter)
    } finally {
      if (guardBeforeEvolution) {
        rows.unpersist()
      }
    }
  }

  private def hasTargetWrite(actions: Seq[MergeAction]): Boolean = {
    actions.exists {
      case _: UpdateAction | _: DeleteAction => true
      case _ => false
    }
  }

  private def performMergeForNonPkTable(
      sparkSession: SparkSession,
      mergeWriter: PaimonSparkWriter): Seq[CommitMessage] = {
    // todo: find a more universal way to make read snapshot consistent.
    val readSnapshot = table.snapshotManager().latestSnapshot()
    val targetDS = createDataset(sparkSession, filteredTargetPlan)
    val sourceDS = createDataset(sparkSession, sourceTable)

    // Step1: get the candidate data splits which are filtered by Paimon Predicate.
    val candidateDataSplits =
      findCandidateDataSplits(targetOnlyCondition.getOrElse(TrueLiteral), relation)
    val dataFilePathToMeta = candidateFileMap(candidateDataSplits)

    if (deletionVectorsEnabled) {
      // Step2: generate dataset that should contains ROW_KIND, FILE_PATH, ROW_INDEX columns
      val filteredDf = createDataset(
        sparkSession,
        createNewScanPlan(
          candidateReadSplits(
            candidateDataSplits,
            targetOnlyCondition.getOrElse(TrueLiteral),
            relation),
          relation,
          targetOnlyCondition)
      )
      val ds = constructChangedRows(
        sparkSession,
        selectWithDvMeta(filteredDf),
        remainDeletedRow = true,
        extraMetadataCols = dvMetaCols)

      ds.cache()
      try {
        // Step3: filter rows that should be marked as DELETED in Deletion Vector mode.
        val dvDS = ds.where(
          s"$ROW_KIND_COL = ${RowKind.DELETE.toByteValue} or $ROW_KIND_COL = ${RowKind.UPDATE_AFTER.toByteValue}")
        val deletionVectors = collectDeletionVectors(dataFilePathToMeta, dvDS, sparkSession)
        val indexCommitMsg = mergeWriter.persistDeletionVectors(deletionVectors, readSnapshot)

        // Step4: filter rows that should be written as the inserted/updated data.
        val toWriteDS = ds
          .where(
            s"$ROW_KIND_COL = ${RowKind.INSERT.toByteValue} or $ROW_KIND_COL = ${RowKind.UPDATE_AFTER.toByteValue}")
          .drop(FILE_PATH_COLUMN, ROW_INDEX_COLUMN)
        val addCommitMessage = mergeWriter.write(toWriteDS)

        // Step5: commit index and data commit messages
        addCommitMessage ++ indexCommitMsg
      } finally {
        ds.unpersist()
      }
    } else {
      // Files need to be rewritten
      val filePathsToRewritten = mutable.Set.empty[String]
      // Files need to be read, but not rewritten
      val filePathsToRead = mutable.Set.empty[String]

      // If there is filter, we need to output the __paimon__file_path metadata column explicitly.
      val targetDSWithFilePathCol = targetOnlyCondition.fold(targetDS) {
        condition =>
          createDataset(sparkSession, Filter.apply(condition, relation.withMetadataColumns()))
      }

      def findTouchedFiles0(joinType: String): Array[String] = {
        findTouchedFiles(
          targetDSWithFilePathCol.alias("_left").join(sourceDS, toColumn(mergeCondition), joinType),
          sparkSession,
          "_left." + FILE_PATH_COLUMN)
      }

      if (hasTargetWrite(matchedActions)) {
        filePathsToRewritten ++= findTouchedFiles0("inner")
      } else if (notMatchedActions.nonEmpty) {
        filePathsToRead ++= findTouchedFiles0("inner")
      }

      if (hasTargetWrite(notMatchedBySourceActions)) {
        val noMatchedBySourceFilePaths = findTouchedFiles0("left_anti")
        filePathsToRewritten ++= noMatchedBySourceFilePaths
        filePathsToRead --= noMatchedBySourceFilePaths
      }

      val (filesToRewritten, filesToRewrittenScan) =
        extractFilesAndCreateNewScan(filePathsToRewritten.toArray, dataFilePathToMeta, relation)
      val (_, filesToReadScan) =
        extractFilesAndCreateNewScan(filePathsToRead.toArray, dataFilePathToMeta, relation)

      // If no files need to be rewritten, no need to write row tracking
      val writeRowTracking = coreOptions.rowTrackingEnabled() && filesToRewritten.nonEmpty

      // Add FILE_TOUCHED_COL to mark the row as coming from the touched file, if the row has not been
      // modified and was from touched file, it should be kept too.
      var filesToRewrittenDS =
        createDataset(sparkSession, filesToRewrittenScan).withColumn(FILE_TOUCHED_COL, lit(true))
      if (writeRowTracking) {
        filesToRewrittenDS = selectWithRowTracking(filesToRewrittenDS)
      }

      var filesToReadDS =
        createDataset(sparkSession, filesToReadScan).withColumn(FILE_TOUCHED_COL, lit(false))
      if (writeRowTracking) {
        // For filesToReadScan we don't need to read row tracking meta cols, just add placeholders
        ROW_TRACKING_META_COLUMNS.foreach(
          c => filesToReadDS = filesToReadDS.withColumn(c, lit(null)))
      }

      val toWriteDS = constructChangedRows(
        sparkSession,
        filesToRewrittenDS.union(filesToReadDS),
        writeRowTracking = writeRowTracking).drop(ROW_KIND_COL)

      val rowTrackingNotNull = col(ROW_ID_COLUMN).isNotNull
      val rowTrackingNull = col(ROW_ID_COLUMN).isNull
      val addCommitMessageBuilder = Seq.newBuilder[CommitMessage]
      if (writeRowTracking) {
        val rowTrackingWriter = mergeWriter.withRowTracking()
        addCommitMessageBuilder ++= rowTrackingWriter.write(toWriteDS.filter(rowTrackingNotNull))
        addCommitMessageBuilder ++= mergeWriter.write(
          toWriteDS.filter(rowTrackingNull).drop(ROW_ID_COLUMN, SEQUENCE_NUMBER_COLUMN))
      } else {
        addCommitMessageBuilder ++= mergeWriter.write(toWriteDS)
      }

      val addCommitMessage = addCommitMessageBuilder.result()
      val deletedCommitMessage = buildDeletedCommitMessage(filesToRewritten)
      addCommitMessage ++ deletedCommitMessage
    }
  }

  /** Get a Dataset where each of Row has an additional column called _row_kind_. */
  private def constructChangedRows(
      sparkSession: SparkSession,
      targetDataset: Dataset[Row],
      remainDeletedRow: Boolean = false,
      deletionVectorEnabled: Boolean = false,
      extraMetadataCols: Seq[PaimonMetadataColumn] = Seq.empty,
      writeRowTracking: Boolean = false,
      pruneJoinColumns: Boolean = false): Dataset[Row] = {
    val targetPlan = targetDataset.queryExecution.analyzed
    val (targetJoinOutput, sourceJoinOutput) =
      if (pruneJoinColumns) {
        pruneJoinColumnsForMerge(
          mergeCondition,
          matchedActions,
          notMatchedActions,
          notMatchedBySourceActions,
          targetPlan.output,
          sourceTable.output,
          remainDeletedRow || deletionVectorEnabled
        )
      } else {
        (targetPlan.output, sourceTable.output)
      }
    val targetProject =
      Project(targetJoinOutput :+ Alias(Literal(true), TARGET_ROW_COL)(), targetPlan)
    val sourceProject =
      Project(sourceJoinOutput :+ Alias(Literal(true), SOURCE_ROW_COL)(), sourceTable)
    val joinNode =
      Join(sourceProject, targetProject, FullOuter, Some(mergeCondition), JoinHint.NONE)
    val joinedDS = createDataset(sparkSession, joinNode)
    val joinedPlan = joinedDS.queryExecution.analyzed

    val resolver = sparkSession.sessionState.conf.resolver
    def attribute(name: String) = joinedPlan.output.find(attr => resolver(name, attr.name))

    val targetRowNotMatched = IsNull(attribute(SOURCE_ROW_COL).get)
    val sourceRowNotMatched = IsNull(attribute(TARGET_ROW_COL).get)
    val matchedExprs = matchedActions.map(_.condition.getOrElse(TrueLiteral))
    val notMatchedExprs = notMatchedActions.map(_.condition.getOrElse(TrueLiteral))
    val notMatchedBySourceExprs =
      notMatchedBySourceActions.map(_.condition.getOrElse(TrueLiteral))

    val extraMetadataAttributes =
      extraMetadataCols.flatMap(metadataCol => attribute(metadataCol.name))
    val (rowIdAttr, sequenceNumberAttr) = if (writeRowTracking) {
      (
        attribute(SpecialFields.ROW_ID.name()).get,
        attribute(SpecialFields.SEQUENCE_NUMBER.name()).get)
    } else {
      (null, null)
    }

    val writeColumnCount =
      if (targetDeleteOutput.nonEmpty) targetDeleteOutput.size else targetTable.output.size
    val targetOutput: Seq[Expression] = if (writeRowTracking) {
      filteredTargetPlan.output ++ Seq(rowIdAttr, sequenceNumberAttr)
    } else if (pruneJoinColumns) {
      // Templates span the full output schema; NULL-filled slots belong only to rows the processor
      // drops, or to DELETE rows, which force unpruned columns.
      val keptExprIds = targetJoinOutput.map(_.exprId).toSet
      targetPlan.output.take(writeColumnCount).map {
        attr => if (keptExprIds.contains(attr.exprId)) attr else Literal(null, attr.dataType)
      }
    } else {
      filteredTargetPlan.output
    }
    val noopOutput = targetOutput :+ Alias(Literal(NOOP_ROW_KIND_VALUE), ROW_KIND_COL)()
    val keepOutput = targetOutput :+ Alias(Literal(RowKind.INSERT.toByteValue), ROW_KIND_COL)()

    def processMergeActions(actions: Seq[MergeAction]): Seq[Seq[Expression]] = {
      val columnExprs = actions.map {
        case PaimonUpdateAction(_, assignments) =>
          var exprs: Seq[Expression] = assignments.map(_.value)
          if (writeRowTracking) {
            exprs ++= Seq(rowIdAttr, Literal(null))
          }
          exprs :+ Literal(RowKind.UPDATE_AFTER.toByteValue)
        case DeleteAction(_) =>
          if (remainDeletedRow || deletionVectorEnabled) {
            val deleteOutput =
              if (targetDeleteOutput.nonEmpty) targetDeleteOutput else targetOutput
            deleteOutput :+ Literal(RowKind.DELETE.toByteValue)
          } else {
            // If RowKind = NOOP_ROW_KIND_VALUE, then these rows will be dropped in MergeIntoProcessor.processPartition by default.
            // If these rows still need to be remained, set MergeIntoProcessor.remainNoopRow true.
            noopOutput
          }
        case InsertAction(_, assignments) =>
          var exprs: Seq[Expression] = assignments.map(_.value)
          if (writeRowTracking) {
            exprs ++= Seq(rowIdAttr, sequenceNumberAttr)
          }
          exprs :+ Literal(RowKind.INSERT.toByteValue)
      }

      columnExprs.map(exprs => exprs ++ extraMetadataAttributes)
    }

    val matchedOutputs = processMergeActions(matchedActions)
    val notMatchedBySourceOutputs = processMergeActions(notMatchedBySourceActions)
    val notMatchedOutputs = processMergeActions(notMatchedActions)
    val outputFields = mutable.ArrayBuffer(targetTable.schema.fields.take(writeColumnCount): _*)
    if (writeRowTracking) {
      outputFields += PaimonMetadataColumn.ROW_ID.toStructField
      outputFields += PaimonMetadataColumn.SEQUENCE_NUMBER.toStructField
    }
    outputFields += StructField(ROW_KIND_COL, ByteType)
    outputFields ++= extraMetadataCols.map(_.toStructField)
    val outputSchema = StructType(outputFields.toSeq)

    val joinedRowEncoder = EncoderUtils.encode(joinedPlan.schema)
    val outputEncoder = EncoderUtils.encode(outputSchema).resolveAndBind()

    val processor = MergeIntoProcessor(
      joinedPlan.output,
      targetRowNotMatched,
      sourceRowNotMatched,
      matchedExprs,
      matchedOutputs,
      notMatchedBySourceExprs,
      notMatchedBySourceOutputs,
      notMatchedExprs,
      notMatchedOutputs,
      noopOutput,
      keepOutput,
      joinedRowEncoder,
      outputEncoder
    )
    joinedDS.mapPartitions(processor.processPartition)(outputEncoder).toDF()
  }

  private def checkMatchRationality(sparkSession: SparkSession): Unit = {
    if (matchedActions.nonEmpty) {
      val targetDS = createDataset(sparkSession, filteredTargetPlan)
        .withColumn(ROW_ID_COL, monotonically_increasing_id())
      val sourceDS = createDataset(sparkSession, sourceTable)
      val count = sourceDS
        .join(targetDS, toColumn(mergeCondition), "inner")
        .select(col(ROW_ID_COL), lit(1).as("one"))
        .groupBy(ROW_ID_COL)
        .agg(sum("one").as("count"))
        .filter("count > 1")
        .count()
      if (count > 0) {
        throw new RuntimeException(
          "Can't execute this MergeInto when there are some target rows that each of " +
            "them match more than one source rows. It may lead to an unexpected result.")
      }
    }
  }
}

object MergeIntoPaimonTable {
  private val ROW_ID_COL = "_row_id_"
  private val SOURCE_ROW_COL = "_source_row_"
  private val TARGET_ROW_COL = "_target_row_"
  private val FILE_TOUCHED_COL = "_file_touched_col_"
  // +I, +U, -U, -D
  private val ROW_KIND_COL: String = SparkSystemColumns.ROW_KIND_COL
  private val NOOP_ROW_KIND_VALUE: Byte = "-1".toByte

  /**
   * Computes the target/source columns that must survive the merge join: the references of the
   * merge condition plus every action's condition and assignment values, in the original output
   * order. A DELETE clause materializes `-D` records carrying the full target row (its value is
   * consumed by the merge engines), so with deleted rows the target side is not pruned.
   */
  private[commands] def pruneJoinColumnsForMerge(
      mergeCondition: Expression,
      matchedActions: Seq[MergeAction],
      notMatchedActions: Seq[MergeAction],
      notMatchedBySourceActions: Seq[MergeAction],
      targetOutput: Seq[Attribute],
      sourceOutput: Seq[Attribute],
      remainDeletedRow: Boolean): (Seq[Attribute], Seq[Attribute]) = {
    val actionExpressions =
      (matchedActions ++ notMatchedActions ++ notMatchedBySourceActions).flatMap {
        case PaimonUpdateAction(condition, assignments) =>
          condition.toSeq ++ assignments.map(_.value)
        case InsertAction(condition, assignments) =>
          condition.toSeq ++ assignments.map(_.value)
        case DeleteAction(condition) => condition.toSeq
        case _ => Seq.empty[Expression]
      }
    val referencedExprIds =
      (mergeCondition +: actionExpressions).flatMap(_.references).map(_.exprId).toSet
    val keepFullTargetRows =
      remainDeletedRow &&
        (matchedActions ++ notMatchedBySourceActions).exists(_.isInstanceOf[DeleteAction])
    val neededTarget =
      if (keepFullTargetRows) {
        targetOutput
      } else {
        targetOutput.filter(attr => referencedExprIds.contains(attr.exprId))
      }
    val neededSource = sourceOutput.filter(attr => referencedExprIds.contains(attr.exprId))
    (neededTarget, neededSource)
  }

  private case class MergeIntoProcessor(
      joinedAttributes: Seq[Attribute],
      targetRowHasNoMatch: Expression,
      sourceRowHasNoMatch: Expression,
      matchedConditions: Seq[Expression],
      matchedOutputs: Seq[Seq[Expression]],
      notMatchedBySourceConditions: Seq[Expression],
      notMatchedBySourceOutputs: Seq[Seq[Expression]],
      notMatchedConditions: Seq[Expression],
      notMatchedOutputs: Seq[Seq[Expression]],
      noopCopyOutput: Seq[Expression],
      keepOutput: Seq[Expression],
      joinedRowEncoder: ExpressionEncoder[Row],
      outputRowEncoder: ExpressionEncoder[Row]
  ) extends Serializable {

    private val rowKindColumnIndex: Int = outputRowEncoder.schema.fieldIndex(ROW_KIND_COL)

    private val fileTouchedColumnIndex: Int =
      SparkRowUtils.getFieldIndex(joinedRowEncoder.schema, FILE_TOUCHED_COL)

    private def generateProjection(exprs: Seq[Expression]): UnsafeProjection = {
      UnsafeProjection.create(exprs, joinedAttributes)
    }

    private def generatePredicate(expr: Expression): BasePredicate = {
      GeneratePredicate.generate(expr, joinedAttributes)
    }

    private def fromTouchedFile(row: InternalRow): Boolean = {
      fileTouchedColumnIndex != -1 && row.getBoolean(fileTouchedColumnIndex)
    }

    private def unusedRow(row: InternalRow): Boolean = {
      row.getByte(rowKindColumnIndex) == NOOP_ROW_KIND_VALUE
    }

    def processPartition(rowIterator: Iterator[Row]): Iterator[Row] = {
      val targetRowHasNoMatchPred = generatePredicate(targetRowHasNoMatch)
      val sourceRowHasNoMatchPred = generatePredicate(sourceRowHasNoMatch)
      val matchedPreds = matchedConditions.map(generatePredicate)
      val matchedProjs = matchedOutputs.map(generateProjection)
      val notMatchedBySourcePreds = notMatchedBySourceConditions.map(generatePredicate)
      val notMatchedBySourceProjs = notMatchedBySourceOutputs.map(generateProjection)
      val notMatchedPreds = notMatchedConditions.map(generatePredicate)
      val notMatchedProjs = notMatchedOutputs.map(generateProjection)
      val noopCopyProj = generateProjection(noopCopyOutput)
      val keepProj = generateProjection(keepOutput)
      val outputProj = UnsafeProjection.create(outputRowEncoder.schema)

      def processRow(inputRow: InternalRow): InternalRow = {
        def applyPreds(preds: Seq[BasePredicate], projs: Seq[UnsafeProjection]): InternalRow = {
          preds.zip(projs).find { case (predicate, _) => predicate.eval(inputRow) } match {
            case Some((_, projections)) =>
              projections.apply(inputRow)
            case None =>
              // keep the row if it is from touched file and not be matched
              if (fromTouchedFile(inputRow)) {
                keepProj.apply(inputRow)
              } else {
                noopCopyProj.apply(inputRow)
              }
          }
        }

        if (targetRowHasNoMatchPred.eval(inputRow)) {
          applyPreds(notMatchedBySourcePreds, notMatchedBySourceProjs)
        } else if (sourceRowHasNoMatchPred.eval(inputRow)) {
          applyPreds(notMatchedPreds, notMatchedProjs)
        } else {
          applyPreds(matchedPreds, matchedProjs)
        }
      }

      val toRow = joinedRowEncoder.createSerializer()
      val fromRow = outputRowEncoder.createDeserializer()
      rowIterator
        .map(toRow)
        .map(processRow)
        .filterNot(unusedRow)
        .map(notDeletedInternalRow => fromRow(outputProj(notDeletedInternalRow)))
    }
  }

}
