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

import org.apache.paimon.spark.{SparkTable, SparkTypeUtils}
import org.apache.paimon.spark.catalyst.Compatibility
import org.apache.paimon.spark.catalyst.analysis.expressions.ExpressionHelper
import org.apache.paimon.spark.commands.SchemaEvolutionHelper
import org.apache.paimon.spark.schema.PaimonMetadataColumn.{charKeyBucketColumn, charPrimaryKeysForWriteback}
import org.apache.paimon.spark.util.OptionUtils
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.types.DataTypes

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.Resolver
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, Cast, Expression, ExprId, GetStructField, If, IsNull, Literal, MapKeys, MapValues, NamedLambdaVariable}
import org.apache.spark.sql.catalyst.plans.logical.{Assignment, DeleteAction, InsertAction, MergeAction, MergeIntoTable}
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, MetadataColumnHelper}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.sql.types.{ArrayType, CharType, DataType, MapType, MetadataBuilder, StringType, StructField, StructType, VarcharType}

import java.util.UUID

/**
 * MERGE INTO schema evolution (merge-schema=true). Computes the evolved schema in memory and
 * rewrites the merge plan so that action alignment targets the new columns; the actual schema
 * commit is deferred to execution (the merge command's `run`).
 *
 * Triggered by `UPDATE *` / `INSERT *` or explicit source-bound assignment keys. Scoped to source
 * columns referenced in matched/not-matched actions.
 */
trait MergeSchemaEvolutionHelper extends ExpressionHelper {

  protected def evolveTargetIfNeeded(
      merge: MergeIntoTable,
      relation: DataSourceV2Relation,
      v2Table: SparkTable,
      spark: SparkSession,
      resolveNotMatchedBySource: MergeIntoTable => Seq[MergeAction])
      : Option[(MergeIntoTable, DataSourceV2Relation, SparkTable)] = {
    if (!OptionUtils.writeMergeSchemaEnabled()) return None

    val notMatchedBySourceActions = resolveNotMatchedBySource(merge)
    val allActions = merge.matchedActions ++ merge.notMatchedActions ++ notMatchedBySourceActions
    if (
      !allActions
        .exists(a => PaimonMergeActionTags.isFromStar(a) || hasSourceBoundKey(a, merge))
    ) {
      return None
    }

    val resolver = spark.sessionState.conf.resolver
    val scopedActions = merge.matchedActions ++ merge.notMatchedActions
    val sourceExprIds: Set[ExprId] = merge.sourceTable.output.map(_.exprId).toSet
    val containsStar = scopedActions.exists(PaimonMergeActionTags.isFromStar)
    val scopedNames: Set[String] = if (containsStar) {
      merge.sourceTable.output.map(_.name).toSet
    } else {
      scopedActions
        .flatMap(extractAssignments)
        .collect {
          case Assignment(attr: Attribute, _) if sourceExprIds.contains(attr.exprId) => attr.name
        }
        .toSet
    }

    val fileStoreTable = v2Table.getTable.asInstanceOf[FileStoreTable]
    // Keep declared CHAR/VARCHAR types from source fields so new columns preserve their declared
    // types and existing CHAR/VARCHAR columns (including keys and map keys) are not erased to
    // unbounded STRING while still keeping wider target string types intact.
    val targetRawSchema = SparkTypeUtils.fromPaimonRowType(fileStoreTable.schema().logicalRowType())
    val sourceSchema = StructType(
      merge.sourceTable.output
        .filter(a => scopedNames.exists(n => resolver(n, a.name)))
        .map {
          a =>
            val targetType =
              targetRawSchema.fields.find(t => resolver(t.name, a.name)).map(_.dataType)
            val rawType = CharVarcharUtils.getRawType(a.metadata).getOrElse(a.dataType)
            val dataType = sourceTypeForEvolution(targetType, a.dataType, rawType, resolver)
            StructField(a.name, dataType, a.nullable)
        })
    // Compute the evolved schema in memory only; the actual schema commit is deferred to execution
    // (the merge command's run / the V2 write's toBatch) so analysis stays side-effect-free. The
    // evolved relation presents the new columns to the plan; existing rows read them as NULL.
    val updatedFileStoreTable = SchemaEvolutionHelper
      .evolvedTableInMemory(fileStoreTable, sourceSchema, spark)
      .getOrElse(return None)

    val updatedV2Table = v2Table.copy(table = updatedFileStoreTable)
    val (oldData, oldMetadata) = if (charPrimaryKeysForWriteback(fileStoreTable).nonEmpty) {
      val referencedIds =
        (merge.mergeCondition.references ++ allActions.flatMap(_.references)).map(_.exprId).toSet
      val (metadata, data) = relation.output.partition(_.isMetadataCol)
      (data, metadata.filter(attr => referencedIds.contains(attr.exprId)))
    } else {
      (relation.output, Nil)
    }
    val newData = buildEvolvedOutput(
      SparkTypeUtils.fromPaimonRowType(updatedFileStoreTable.schema().logicalRowType()),
      oldData,
      resolver)
    val oldBucketName = charKeyBucketColumn(fileStoreTable).name
    val newBucketName = charKeyBucketColumn(updatedFileStoreTable).name
    val dataRelation =
      SparkShimLoader.shim.copyDataSourceV2Relation(relation, updatedV2Table, newData)
    val newMetadata = oldMetadata.map {
      case attr if attr.name == oldBucketName && oldBucketName != newBucketName =>
        // The predicate still references this metadata by expression ID. Give it the name
        // the evolved scan uses, freeing the old name for the new data column.
        dataRelation.metadataOutput
          .find(_.name == newBucketName)
          .get
          .withExprId(attr.exprId)
      case attr if newData.exists(field => resolver(attr.name, field.name)) =>
        throw new IllegalArgumentException(
          s"MERGE schema evolution cannot add column '${attr.name}' while the statement reads it as metadata.")
      case attr => attr
    }
    val newOutput = newData ++ newMetadata
    val updatedRelation =
      if (newMetadata.isEmpty) dataRelation
      else SparkShimLoader.shim.copyDataSourceV2Relation(dataRelation, updatedV2Table, newOutput)
    val updatedTargetTable = merge.targetTable.transform {
      case r: DataSourceV2Relation if r eq relation => updatedRelation
    }

    val newAttrs = {
      val oldNames = oldData.map(_.name).toSet
      newData.filterNot(a => oldNames.exists(resolver(_, a.name)))
    }
    // Refresh target-side refs to the NEW dataType — `semanticEquals` checks dataType too.
    val newAttrById: Map[ExprId, AttributeReference] = newOutput.map(a => a.exprId -> a).toMap
    val evolvedTypes: Map[ExprId, (DataType, Option[DataType])] = oldData.flatMap {
      attr =>
        val oldRawType = CharVarcharUtils.getRawType(attr.metadata)
        newAttrById.get(attr.exprId).collect {
          case evolved
              if evolved.dataType != attr.dataType ||
                CharVarcharUtils.getRawType(evolved.metadata) != oldRawType =>
            attr.exprId -> (attr.dataType, oldRawType)
        }
    }.toMap
    val refresh = refreshTargetRefs(newAttrById) _
    val transformOne =
      transformAction(refresh, newAttrs, merge.sourceTable.output, evolvedTypes, resolver) _

    val updatedMerge = SparkShimLoader.shim.createMergeIntoTable(
      updatedTargetTable,
      merge.sourceTable,
      refresh(merge.mergeCondition),
      merge.matchedActions.map(transformOne),
      merge.notMatchedActions.map(transformOne),
      notMatchedBySourceActions.map(transformOne),
      withSchemaEvolution = false
    )
    Some((updatedMerge, updatedRelation, updatedV2Table))
  }

  protected def alignAllMergeActions(
      m: MergeIntoTable,
      targetOutput: Seq[Attribute]): MergeIntoTable = {
    val mergeSchemaEnabled = OptionUtils.writeMergeSchemaEnabled()
    val shim = SparkShimLoader.shim
    val resolver = new PaimonAssignmentUtils(
      PaimonRelation.getPaimonRelation(m.targetTable).table.name())
    shim.createMergeIntoTable(
      m.targetTable,
      m.sourceTable,
      m.mergeCondition,
      resolver.alignActions(m.matchedActions, targetOutput, mergeSchemaEnabled),
      resolver.alignActions(m.notMatchedActions, targetOutput, mergeSchemaEnabled),
      resolver.alignActions(shim.notMatchedBySourceActions(m), targetOutput, mergeSchemaEnabled),
      withSchemaEvolution = false
    )
  }

  /**
   * Reuse existing attribute ids; fabricate ones for new fields. As `DataSourceV2Relation.create`
   * does, CHAR/VARCHAR become STRING with the declared type kept in the metadata, which replaces
   * the one an existing attribute carries.
   */
  private def buildEvolvedOutput(
      mergedSparkSchema: StructType,
      oldOutput: Seq[Attribute],
      resolver: Resolver): Seq[AttributeReference] = {
    CharVarcharUtils.replaceCharVarcharWithStringInSchema(mergedSparkSchema).map {
      field =>
        oldOutput.find(a => resolver(a.name, field.name)) match {
          case Some(existing: AttributeReference) =>
            val builder =
              new MetadataBuilder().withMetadata(
                CharVarcharUtils.cleanAttrMetadata(existing).metadata)
            CharVarcharUtils
              .getRawTypeString(field.metadata)
              .foreach(builder.putString(PaimonOutputResolver.CHAR_VARCHAR_TYPE_STRING_KEY, _))
            val metadata = builder.build()
            existing.copy(
              dataType = field.dataType,
              nullable = field.nullable,
              metadata = metadata)(exprId = existing.exprId, qualifier = existing.qualifier)
          case _ => AttributeReference(field.name, field.dataType, field.nullable, field.metadata)()
        }
    }
  }

  /** Rewrite target-side `AttributeReference`s to the NEW attribute; source-side refs untouched. */
  private def refreshTargetRefs(newAttrById: Map[ExprId, AttributeReference])(
      expr: Expression): Expression = expr.transformUp {
    // Keep the reference's qualifier: the relation's attributes have none, and the commands match
    // references against the qualified target output.
    case ar: AttributeReference =>
      newAttrById.get(ar.exprId).map(_.withQualifier(ar.qualifier)).getOrElse(ar)
  }

  /**
   * Single pass per action: refresh target refs + rebind source-bound keys to the evolved target +
   * fill remaining new columns (`*`-actions pull from source by name, explicit clauses NULL).
   */
  private def transformAction(
      refresh: Expression => Expression,
      newAttrs: Seq[AttributeReference],
      sourceOutput: Seq[Attribute],
      evolvedTypes: Map[ExprId, (DataType, Option[DataType])],
      resolver: Resolver)(action: MergeAction): MergeAction = {
    val fromStar = PaimonMergeActionTags.isFromStar(action)
    val sourceExprIds = sourceOutput.map(_.exprId).toSet
    val newAttrByName: Map[String, AttributeReference] = newAttrs.map(a => a.name -> a).toMap

    def transformAssignments(assignments: Seq[Assignment]): Seq[Assignment] = {
      val covered = scala.collection.mutable.Set.empty[String]
      val transformed = assignments.map {
        case Assignment(key: Attribute, value) if sourceExprIds.contains(key.exprId) =>
          newAttrByName
            .collectFirst {
              case (name, target) if resolver(name, key.name) =>
                covered += target.name
                Assignment(target, refresh(value))
            }
            .getOrElse(Assignment(refresh(key), refresh(value)))
        case Assignment(key, value) =>
          // When read-side padding wrapped the target relation, Spark's
          // ResolveRowLevelCommandAssignments may have cast or length-checked the assignment
          // against the old target type (top-level or nested struct field). Unwrap that
          // compiler-added wrapper so alignment resolves the raw value against the evolved type.
          val unwrapped = resolveNestedOldType(key, evolvedTypes)
            .map {
              case (oldDataType, oldRawType) =>
                stripPrematureAssignmentWrap(value, oldDataType, oldRawType)
            }
            .getOrElse(value)
          Assignment(refresh(key), refresh(unwrapped))
      }
      val fill = newAttrs.filterNot(a => covered.exists(resolver(_, a.name))).map {
        attr =>
          val value: Expression = if (fromStar) {
            sourceOutput
              .find(s => resolver(s.name, attr.name))
              .map(s => castIfNeeded(s, attr.dataType))
              .getOrElse(Literal(null, attr.dataType))
          } else {
            Literal(null, attr.dataType)
          }
          Assignment(attr, value)
      }
      transformed ++ fill
    }

    val shim = SparkShimLoader.shim
    val rebuilt = action match {
      case DeleteAction(condition) =>
        DeleteAction(condition.map(refresh))
      case PaimonUpdateAction(condition, assignments) =>
        shim.createUpdateAction(condition.map(refresh), transformAssignments(assignments))
      case InsertAction(condition, assignments) =>
        shim.createInsertAction(condition.map(refresh), transformAssignments(assignments))
      case other => other
    }
    PaimonMergeActionTags.carryFromStar(action, rebuilt)
  }

  private def sourceTypeForEvolution(
      targetType: Option[DataType],
      sourceDataType: DataType,
      sourceRawType: DataType,
      resolver: Resolver): DataType = {
    (sourceDataType, sourceRawType) match {
      case (dataStruct: StructType, rawStruct: StructType)
          if dataStruct.fields.length == rawStruct.fields.length =>
        val targetFields =
          targetType.collect { case ts: StructType => ts.fields }.getOrElse(Array.empty)
        val mergedFields = dataStruct.fields.zip(rawStruct.fields).map {
          case (df, rf) =>
            val targetField = targetFields.find(tf => resolver(tf.name, df.name))
            val fieldRawType = CharVarcharUtils.getRawType(df.metadata).getOrElse(rf.dataType)
            val mergedType = sourceTypeForEvolution(
              targetField.map(_.dataType),
              df.dataType,
              fieldRawType,
              resolver)
            StructField(df.name, mergedType, df.nullable)
        }
        StructType(mergedFields)
      case (dataArr: ArrayType, rawArr: ArrayType) =>
        val targetElem = targetType.collect { case ta: ArrayType => ta.elementType }
        ArrayType(
          sourceTypeForEvolution(targetElem, dataArr.elementType, rawArr.elementType, resolver),
          dataArr.containsNull)
      case (dataMap: MapType, rawMap: MapType) =>
        val targetKey = targetType.collect { case tm: MapType => tm.keyType }
        val targetVal = targetType.collect { case tm: MapType => tm.valueType }
        MapType(
          sourceTypeForEvolution(targetKey, dataMap.keyType, rawMap.keyType, resolver),
          sourceTypeForEvolution(targetVal, dataMap.valueType, rawMap.valueType, resolver),
          dataMap.valueContainsNull
        )
      case _ =>
        (targetType, sourceDataType, sourceRawType) match {
          case (Some(StringType), StringType, _: CharType) =>
            StringType
          case (Some(StringType), StringType, _: VarcharType) =>
            StringType
          case (Some(t: VarcharType), StringType, s: VarcharType) =>
            if (t.length >= s.length) t else s
          case (Some(t: VarcharType), StringType, s: CharType) =>
            if (t.length >= s.length) t
            else SparkTypeUtils.fromPaimonType(DataTypes.VARCHAR(s.length))
          case (Some(t: CharType), StringType, s: CharType) =>
            if (t.length >= s.length) t else s
          case (Some(t: CharType), StringType, s: VarcharType) =>
            if (s.length >= t.length) s
            else SparkTypeUtils.fromPaimonType(DataTypes.VARCHAR(t.length))
          case (_, StringType, raw) =>
            raw
          case _ =>
            sourceDataType
        }
    }
  }

  private def resolveNestedOldType(
      key: Expression,
      evolvedTypes: Map[ExprId, (DataType, Option[DataType])])
      : Option[(DataType, Option[DataType])] = {
    def collectOrdinals(expr: Expression, acc: List[Int]): Option[(ExprId, List[Int])] =
      expr match {
        case attr: Attribute => Some((attr.exprId, acc))
        case GetStructField(child, ordinal, _) => collectOrdinals(child, ordinal :: acc)
        case _ => None
      }
    def descend(dt: DataType, path: List[Int]): Option[DataType] = path match {
      case Nil => Some(dt)
      case ord :: rest =>
        dt match {
          case st: StructType if ord >= 0 && ord < st.fields.length =>
            descend(st.fields(ord).dataType, rest)
          case _ => None
        }
    }
    collectOrdinals(key, Nil).flatMap {
      case (rootId, ordinals) =>
        evolvedTypes.get(rootId).flatMap {
          case (rootDataType, rootRawType) =>
            descend(rootDataType, ordinals).map {
              leafDataType => (leafDataType, rootRawType.flatMap(descend(_, ordinals)))
            }
        }
    }
  }

  private def normalizeLambdaVars(expr: Expression): Expression = {
    val zeroUuid = new UUID(0L, 0L)
    val ids = scala.collection.mutable.Map.empty[ExprId, ExprId]
    var next = 0L
    expr.transform {
      case v: NamedLambdaVariable =>
        val normalizedId = ids.getOrElseUpdate(
          v.exprId, {
            val id = ExprId(next, zeroUuid)
            next += 1
            id
          })
        v.copy(exprId = normalizedId, value = null)
    }
  }

  private def stripPrematureAssignmentWrap(
      value: Expression,
      oldDataType: DataType,
      oldRawType: Option[DataType]): Expression = {
    val withoutLengthCheck = oldRawType
      .filter(CharVarcharUtils.hasCharVarchar)
      .flatMap {
        rawType =>
          val normalizedValue = normalizeLambdaVars(value)
          val candidates = (
            value.children.headOption.toSeq ++
              (value match {
                case If(IsNull(child), _, _) => Seq(child)
                case _ => Nil
              }) ++
              value.collect {
                case GetStructField(child, _, _) => child
                case MapKeys(child) => child
                case MapValues(child) => child
              }
          ).distinct
          candidates.find {
            child =>
              normalizeLambdaVars(CharVarcharUtils.stringLengthCheck(child, rawType)) ==
                normalizedValue
          }
      }
      .getOrElse(value)
    withoutLengthCheck match {
      case cast: Cast
          if DataType.equalsStructurally(cast.dataType, oldDataType, ignoreNullability = true) &&
            cast.getTagValue(Compatibility.castByTableInsertionTag).isDefined =>
        cast.child
      case other => other
    }
  }
  private def hasSourceBoundKey(action: MergeAction, merge: MergeIntoTable): Boolean = {
    val sourceSet = merge.sourceTable.outputSet
    val targetSet = merge.targetTable.outputSet
    extractAssignments(action).exists(_.key match {
      case attr: Attribute => sourceSet.contains(attr) && !targetSet.contains(attr)
      case _ => false
    })
  }

  private def extractAssignments(action: MergeAction): Seq[Assignment] = action match {
    case PaimonUpdateAction(_, assignments) => assignments
    case InsertAction(_, assignments) => assignments
    case _ => Nil
  }
}
