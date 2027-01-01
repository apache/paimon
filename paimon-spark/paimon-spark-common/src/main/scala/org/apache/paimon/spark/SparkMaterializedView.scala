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

import org.apache.paimon.CoreOptions
import org.apache.paimon.CoreOptions.{BUCKET, DATA_EVOLUTION_ENABLED, DELETION_VECTORS_ENABLED, MATERIALIZED_TABLE_DEFINITION_QUERY, ROW_TRACKING_ENABLED, TYPE}
import org.apache.paimon.TableType
import org.apache.paimon.catalog.Catalog.ViewNotExistException
import org.apache.paimon.data.InternalRow
import org.apache.paimon.options.{CatalogOptions, ConfigOption, Options}
import org.apache.paimon.predicate.{Predicate => PaimonPredicate}
import org.apache.paimon.spark.catalog.SupportView
import org.apache.paimon.spark.catalyst.analysis.expressions.ExpressionHelper
import org.apache.paimon.spark.data.SparkInternalRow
import org.apache.paimon.table.{AppendOnlyFileStoreTable, FileStoreTable}
import org.apache.paimon.table.materialized.{DataEvolutionMaterializedDistinctRefresh, DataEvolutionMaterializedGroupRefresh, DataEvolutionMaterializedJoinRefresh, DataEvolutionMaterializedQueryRefresh, DataEvolutionMaterializedScalarRefresh, DataEvolutionMaterializedTableRefresh, MaterializedTableFields}
import org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.Projection
import org.apache.paimon.types.{DataType, DataTypeChecks, DataTypeRoot, RowType}

import org.apache.spark.sql.{PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.{EliminateSubqueryAliases, FunctionRegistry, Resolver, TableAlreadyExistsException, UnresolvedFunction, UnresolvedHaving, UnresolvedRelation}
import org.apache.spark.sql.catalyst.expressions.{Alias, And, AttributeReference, BinaryComparison, EqualTo, Expression, In, IsNotNull, IsNull, Literal, NamedExpression, Not, Or, Predicate, SubqueryExpression, Unevaluable, UnsafeProjection, UserDefinedExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction, Average, Count, Max, Min, Percentile, Sum}
import org.apache.spark.sql.catalyst.optimizer.ReplaceExpressions
import org.apache.spark.sql.catalyst.planning.{OperationHelper, PhysicalOperation}
import org.apache.spark.sql.catalyst.plans.{FullOuter, Inner, JoinType, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Distinct, Expand, Filter, Generate, GlobalLimit, Join, LocalRelation, LogicalPlan, Project, SetOperation, SubqueryAlias, Union, Window}
import org.apache.spark.sql.catalyst.trees.TreePattern
import org.apache.spark.sql.catalyst.trees.TreePattern.CURRENT_LIKE
import org.apache.spark.sql.connector.catalog.{Identifier, StagingTableCatalog, Table, TableCatalog}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.sql.types.{BooleanType, ByteType, DataType => SparkDataType, DateType, DecimalType, IntegerType, LongType, ShortType, StringType, StructField, StructType}
import org.apache.spark.unsafe.types.UTF8String

import java.util.ServiceLoader

import scala.annotation.tailrec
import scala.collection.JavaConverters._

/** Creates and refreshes a Data Evolution materialized view from its SQL definition. */
private[spark] object SparkMaterializedView extends ExpressionHelper {

  private val SelectRequirement =
    "The materialized table definition must be a SELECT over one Paimon table, an " +
      "aggregate over one Paimon table, or an equality JOIN of two Paimon tables."
  private val GroupRequirement =
    "A materialized GROUP BY requires one physical scalar key over a single Paimon table."
  private val JoinTypes: Set[JoinType] =
    Set(Inner, LeftOuter, RightOuter, FullOuter, LeftSemi, LeftAnti)
  // SQL variables were introduced in Spark 4. Keep this check compatible with Spark 3.
  private val VariableReferencePattern = TreePattern.values.find(_.toString == "VARIABLE_REFERENCE")

  private val ForbiddenPropertyKeys = Set(
    TableCatalog.PROP_PROVIDER,
    TableCatalog.PROP_COMMENT,
    TableCatalog.PROP_LOCATION,
    TableCatalog.PROP_OWNER,
    TableCatalog.PROP_EXTERNAL,
    TableCatalog.PROP_IS_MANAGED_LOCATION
  ) ++ Seq[ConfigOption[_]](
    CoreOptions.PRIMARY_KEY,
    CoreOptions.PARTITION,
    CoreOptions.BUCKET_KEY,
    CoreOptions.BRANCH,
    CoreOptions.PATH,
    CatalogOptions.TABLE_TYPE,
    TYPE,
    CoreOptions.BLOB_FIELD,
    CoreOptions.BLOB_DESCRIPTOR_FIELD,
    CoreOptions.BLOB_VIEW_FIELD,
    CoreOptions.BLOB_AS_DESCRIPTOR,
    CoreOptions.VECTOR_FIELD,
    CoreOptions.PARTITION_EXPIRATION_TIME,
    CoreOptions.SCAN_FALLBACK_SNAPSHOT_BRANCH,
    CoreOptions.SCAN_FALLBACK_DELTA_BRANCH
  ).flatMap(option => option.key() +: option.fallbackKeys().asScala.toSeq.map(_.getKey))

  private lazy val compoundPlanner =
    ServiceLoader.load(classOf[SparkMaterializedViewPlanner]).iterator().asScala.toSeq.headOption

  def create(
      spark: SparkSession,
      catalog: StagingTableCatalog,
      identifier: Identifier,
      definition: String,
      partitionColumns: Seq[String],
      ifNotExists: Boolean,
      comment: Option[String] = None,
      properties: Map[String, String] = Map.empty): Unit = {
    if (catalog.tableExists(identifier) || viewExists(catalog, identifier)) {
      if (ifNotExists) return
      throw new TableAlreadyExistsException(identifier)
    }

    val query = bind(spark, catalog, identifier, definition, creating = true)
    require(
      !query.output.fieldNames.exists(MaterializedTableFields.isInternalColumn),
      s"Column names starting with ${MaterializedTableFields.INTERNAL_COLUMN_PREFIX} " +
        "are reserved for materialized view refreshes."
    )
    val resolver = spark.sessionState.conf.resolver
    val partitionNames = partitionColumns.map {
      name =>
        val matches = query.output.fieldNames.filter(resolver(_, name))
        require(
          matches.length == 1,
          s"Partition column '$name' must resolve to one SELECT output column.")
        matches.head
    }
    require(partitionNames.distinct.size == partitionNames.size, "Duplicate partition columns.")
    val partitions = partitionNames.map(PaimonUtils.identityTransform).toArray
    val normalizedProperties = validateAndNormalizeProperties(properties)
    val tableProperties = normalizedProperties ++ Map(
      TableCatalog.PROP_PROVIDER -> SparkSource.NAME,
      TYPE.key() -> TableType.MATERIALIZED_TABLE.toString,
      MATERIALIZED_TABLE_DEFINITION_QUERY.key() -> definition
    ) ++ comment.map(TableCatalog.PROP_COMMENT -> _).toMap
    val staged =
      try {
        catalog.stageCreate(identifier, query.backingSchema, partitions, tableProperties.asJava)
      } catch {
        case _: TableAlreadyExistsException if ifNotExists => return
      }
    PaimonUtils.withFailureCleanup {
      val view = catalog.loadTable(identifier).asInstanceOf[SparkMaterializedViewTable]
      query.refresh(view.table)
      staged.commitStagedChanges()
    }(staged.abortStagedChanges())
  }

  def refresh(
      spark: SparkSession,
      catalog: StagingTableCatalog,
      identifier: Identifier,
      target: SparkMaterializedViewTable): Unit = {
    val targetTable = target.table
    val definition = targetTable.options().get(MATERIALIZED_TABLE_DEFINITION_QUERY.key())

    def refreshCache(): Unit = {
      val relation = DataSourceV2Relation.create(target, Some(catalog), Some(identifier))
      SparkShimLoader.shim.classicApi.recacheByPlan(spark, relation)
    }

    // A post-commit callback can fail after publishing the refreshed snapshot.
    PaimonUtils.withFailureCleanup {
      bind(spark, catalog, identifier, definition, creating = false).refresh(targetTable)
    }(refreshCache())
    refreshCache()
  }

  private def viewExists(catalog: TableCatalog, identifier: Identifier): Boolean = catalog match {
    case views: SupportView =>
      try {
        views.loadView(identifier)
        true
      } catch {
        case _: ViewNotExistException => false
      }
    case _ => false
  }

  private def bind(
      spark: SparkSession,
      catalog: StagingTableCatalog,
      identifier: Identifier,
      definition: String,
      creating: Boolean): BoundDefinition = {
    require(
      !PaimonUtils.usesSqlVariableSubstitution(definition),
      "The materialized table definition cannot use SQL variable substitution.")

    val session = spark.sessionState
    val namespace = identifier.namespace().toSeq
    val parsed = PaimonUtils.parseQueryCompat(session.sqlParser, definition)
    val (plan, sourceNames) = compoundPlanner match {
      case Some(planner) => planner.analyze(spark, catalog.name(), namespace, parsed)
      case None => analyzeSimple(spark, catalog.name(), namespace, parsed)
    }
    val backingPlan = compoundPlanner.map(_.withAggregateState(plan)).getOrElse(plan)
    val appendSource = hasOrdinaryAppendSource(plan)
    def compound(): BoundDefinition = compoundPlanner match {
      case Some(planner) if appendSource || plan.subqueriesAll.nonEmpty || plan.exists {
            case _: Union | _: SetOperation | _: Generate | _: Expand | _: Join | _: Aggregate |
                _: Window | _: GlobalLimit =>
              true
            case _ => false
          } =>
        BoundDefinition(
          outputSchema(plan.output),
          planner.bind(spark, backingPlan, catalog, identifier, creating),
          outputSchema(backingPlan.output.drop(plan.output.size)).fields.toSeq
        )
      case _ => throw new IllegalArgumentException(SelectRequirement)
    }
    if (appendSource && compoundPlanner.isDefined) {
      require(
        plan.collect { case relation: DataSourceV2Relation => relation }.forall {
          relation => sourceNames.exists(matchesSource(relation, _, session.conf.resolver))
        },
        SelectRequirement
      )
      return compound()
    }
    if ((backingPlan ne plan) || plan.subqueriesAll.nonEmpty) return compound()

    plan match {
      case distinct @ Distinct(PhysicalOperation(projects, filters, relation: DataSourceV2Relation))
          if sourceNames.size == 1 && matchesSource(
            relation,
            sourceNames.head,
            session.conf.resolver) =>
        relation.table match {
          case SparkTable(table: FileStoreTable) =>
            bindDistinct(spark, distinct, projects, filters, relation, table)
          case _ => throw new IllegalArgumentException(SelectRequirement)
        }
      case MaterializedAggregate(aggregate)
          if sourceNames.size == 1 && (compoundPlanner.isEmpty ||
            canBindNativeAggregate(aggregate, sourceNames.head, session.conf.resolver)) =>
        if (compoundPlanner.exists(_.preferIncrementalQuery(plan))) compound()
        else bindAggregate(spark, plan, aggregate, sourceNames.head, session.conf.resolver)
      case PhysicalOperation(projects, filters, relation: DataSourceV2Relation)
          if sourceNames.size == 1 && matchesSource(
            relation,
            sourceNames.head,
            session.conf.resolver) =>
        relation.table match {
          case SparkTable(table: FileStoreTable) =>
            bindProjection(projects, filters, relation, table)
          case _ => throw new IllegalArgumentException(SelectRequirement)
        }
      case PhysicalOperation(
            projects,
            filters,
            Join(
              left: DataSourceV2Relation,
              right: DataSourceV2Relation,
              joinType,
              Some(EqualTo(a: AttributeReference, b: AttributeReference)),
              _))
          if JoinTypes.contains(joinType) && sourceNames.size == 2 &&
            (compoundPlanner.isEmpty || supportsNativeComparison(a.dataType)) && matchesSource(
              left,
              sourceNames.head,
              session.conf.resolver) &&
            matchesSource(right, sourceNames(1), session.conf.resolver) =>
        if (compoundPlanner.exists(_.preferIncrementalQuery(plan))) {
          (left.table, right.table) match {
            case (SparkTable(lhs: FileStoreTable), SparkTable(rhs: FileStoreTable)) =>
              require(
                !DataEvolutionMaterializedQueryRefresh.sameSource(lhs, rhs),
                "A materialized JOIN requires two distinct sources.")
            case _ => throw new IllegalArgumentException(SelectRequirement)
          }
          compound()
        } else bindJoin(spark, plan, projects, filters, joinType, left, right, a, b)
      case _ => compound()
    }
  }

  def hasOrdinaryAppendSource(plan: LogicalPlan): Boolean = plan.exists {
    case relation: DataSourceV2Relation => isOrdinaryAppendSource(relation.table)
    case _ => false
  }

  def isOrdinaryAppendSource(table: Table): Boolean = table match {
    case SparkTable(source: AppendOnlyFileStoreTable) =>
      !source.coreOptions().dataEvolutionEnabled()
    case _ => false
  }

  def analyzeSimple(
      spark: SparkSession,
      catalog: String,
      namespace: Seq[String],
      query: LogicalPlan): (LogicalPlan, Seq[Seq[String]]) = {
    def qualifyAggregate(aggregate: Aggregate): (Aggregate, Seq[Seq[String]]) = {
      val (child, names) = qualifySource(aggregate.child, catalog, namespace)
      (aggregate.copy(child = child), names)
    }
    val (parsed, sourceNames) = query match {
      case distinct @ Distinct(select: Project) =>
        val (child, names) = qualifySource(select.child, catalog, namespace)
        (distinct.copy(child = select.copy(child = child)), names)
      case select: Project =>
        val (child, name) = qualifySource(select.child, catalog, namespace)
        (select.copy(child = child), name)
      case aggregate: Aggregate => qualifyAggregate(aggregate)
      case having @ UnresolvedHaving(_, aggregate: Aggregate) =>
        val (child, names) = qualifyAggregate(aggregate)
        (having.copy(child = child), names)
      case having @ UnresolvedHaving(_, select: Project) =>
        val (child, names) = qualifySource(select.child, catalog, namespace)
        (having.copy(child = select.copy(child = child)), names)
      case _ => throw new IllegalArgumentException(SelectRequirement)
    }
    require(
      !parsed.exists(_.expressions.exists(_.exists(_.isInstanceOf[SubqueryExpression]))),
      SelectRequirement)
    // Some catalog functions read other tables and become literals during analysis.
    require(
      !parsed.exists(_.expressions.exists(_.exists {
        case function: UnresolvedFunction => !isBuiltin(function.nameParts)
        case _ => false
      })),
      "The materialized table definition requires Spark built-in functions."
    )
    val analyzed = PaimonUtils.createDataset(spark, parsed).queryExecution.analyzed
    analyzed.foreach(plan => validateExpressions(plan.expressions))
    (EliminateSubqueryAliases(ReplaceExpressions(analyzed)), sourceNames)
  }

  private object MaterializedAggregate {
    @tailrec
    def unapply(plan: LogicalPlan): Option[Aggregate] = plan match {
      case aggregate: Aggregate => Some(aggregate)
      case project: Project => unapply(project.child)
      case filter: Filter => unapply(filter.child)
      case _ => None
    }
  }

  private object AggregateInputOperation extends OperationHelper {
    override protected val collectAllFilters: Boolean = false

    def unapply(plan: LogicalPlan): Option[(Seq[NamedExpression], Seq[Expression], LogicalPlan)] = {
      // Resolve dependencies without letting projection cost limit alias substitution.
      val (projects, filters, child, _) = collectProjectsAndFilters(plan, alwaysInline = true)
      Some((projects.getOrElse(child.output), filters, child))
    }
  }

  private def canBindNativeAggregate(
      aggregate: Aggregate,
      sourceName: Seq[String],
      resolver: Resolver): Boolean = aggregate.child match {
    case AggregateInputOperation(_, _, source: DataSourceV2Relation)
        if matchesSource(source, sourceName, resolver) =>
      aggregate.groupingExpressions match {
        case Seq() => true
        case Seq(key: AttributeReference) =>
          source.outputSet.contains(key) && supportsNativeComparison(key.dataType)
        case _ => false
      }
    case _ => false
  }

  private def bindAggregate(
      spark: SparkSession,
      plan: LogicalPlan,
      aggregate: Aggregate,
      sourceName: Seq[String],
      resolver: Resolver): BoundDefinition = {
    val key = aggregate.groupingExpressions match {
      case Seq() => None
      case Seq(key: AttributeReference) if supportsNativeComparison(key.dataType) => Some(key)
      case _ => throw new IllegalArgumentException(GroupRequirement)
    }
    val (projects, filters, relation, table) = aggregate.child match {
      case AggregateInputOperation(projects, predicates, source: DataSourceV2Relation)
          if matchesSource(source, sourceName, resolver) && key.forall(source.outputSet.contains) =>
        source.table match {
          case SparkTable(table: FileStoreTable) => (projects, predicates, source, table)
          case _ => throw new IllegalArgumentException(GroupRequirement)
        }
      case _ => throw new IllegalArgumentException(GroupRequirement)
    }
    val aggregates = aggregate.aggregateExpressions.flatMap(_.collect {
      case expression: AggregateExpression => expression
    })
    val aggregateReferences = (aggregate.aggregateExpressions ++ key)
      .flatMap(_.references.iterator.map(_.exprId))
      .toSet
    // Spark can project read-side expressions, such as CHAR padding, above the physical scan.
    val requiredProjects = projects.filter(project => aggregateReferences.contains(project.exprId))
    val references = (requiredProjects ++ filters)
      .flatMap(_.references.iterator.map(_.exprId))
      .toSet
    val inputs = relation.output.filter(attribute => references.contains(attribute.exprId))
    val columns = inputs.map(_.name).asJava
    require(
      requiredProjects.size == aggregateReferences.size &&
        inputs.size == references.size && table.rowType().getFieldNames.containsAll(columns),
      "The materialized table definition can use only physical source columns."
    )
    requireBlobData(table, table.rowType().project(columns), "source")
    val scan = sourcePredicate(filters, relation, table)
    val output = outputSchema(plan.output)
    key match {
      case Some(groupKey) =>
        require(
          aggregates.nonEmpty && aggregates.forall(
            expression =>
              !expression.isDistinct ||
                expression.aggregateFunction.isInstanceOf[Count]),
          "A materialized GROUP BY requires supported aggregates and only COUNT may use DISTINCT."
        )
        val maxReplayRows =
          aggregates.map(expression => groupReplayRows(expression.aggregateFunction)).min
        BoundDefinition(
          output,
          target => {
            val query = new SparkMaterializedGroup(
              spark,
              plan,
              relation,
              groupKey,
              scan,
              columns,
              target.name(),
              output)
            new DataEvolutionMaterializedGroupRefresh(
              table,
              target,
              columns,
              groupKey.name,
              scan.orNull,
              maxReplayRows).refresh(query)
          }
        )
      case None =>
        require(
          aggregates.nonEmpty && aggregates.forall {
            expression =>
              expression.aggregateFunction match {
                case _: Count => true
                case _: Sum | _: Average | _: Min | _: Max => !expression.isDistinct
                case _ => false
              }
          },
          "A scalar materialized view supports COUNT, SUM, AVG, MIN, and MAX. Only COUNT may use DISTINCT."
        )
        val execution = new SparkMaterializedQuery(spark, output)
        val writer: DataEvolutionMaterializedScalarRefresh.ScalarQuery = (target, input) => {
          val pinned = if (input == null) {
            LocalRelation(relation.output)
          } else {
            SparkMaterializedQuery.pinnedRelation(relation, input)
          }
          val result = plan.transformUp {
            case source: DataSourceV2Relation if source == relation => pinned
          }
          execution.write(target, PaimonUtils.createDataset(spark, result))
        }
        BoundDefinition(
          output,
          target =>
            new DataEvolutionMaterializedScalarRefresh(table, target, columns, scan.orNull)
              .refresh(writer))
    }
  }

  private def bindDistinct(
      spark: SparkSession,
      plan: Distinct,
      projects: Seq[NamedExpression],
      filters: Seq[Expression],
      relation: DataSourceV2Relation,
      source: FileStoreTable): BoundDefinition = {
    val references = (projects ++ filters).flatMap(_.references.iterator.map(_.exprId)).toSet
    val inputs = relation.output.filter(attribute => references.contains(attribute.exprId))
    val columns = inputs.map(_.name).asJava
    require(
      inputs.size == references.size && source.rowType().getFieldNames.containsAll(columns),
      "The materialized table definition can use only physical source columns."
    )
    requireBlobData(source, source.rowType().project(columns), "source")
    val keys = projects.map {
      case alias: Alias => alias.child
      case expression => expression
    }
    val output = outputSchema(plan.output)
    val scan = sourcePredicate(filters, relation, source)
    val query = new SparkMaterializedDistinct(spark, plan, keys, relation, scan, output)
    BoundDefinition(
      output,
      target =>
        new DataEvolutionMaterializedDistinctRefresh(source, target, columns).refresh(query))
  }

  // Spark can aggregate in a different order after pruning. Bound intermediate sums so
  // replayed before-images cannot change through rounding or accumulator overflow.
  private[spark] def groupReplayRows(function: AggregateFunction): Long = function match {
    case _: Count => Long.MaxValue
    case min: Min => if (supportsNativeComparison(min.child.dataType)) Long.MaxValue else 0L
    case max: Max => if (supportsNativeComparison(max.child.dataType)) Long.MaxValue else 0L
    case sum: Sum =>
      sum.child.dataType match {
        case ByteType => Long.MaxValue >> 7
        case ShortType => Long.MaxValue >> 15
        case IntegerType => Long.MaxValue >> 31
        case LongType => 1L
        case decimal: DecimalType => decimalReplayRows(decimal)
        case _ => 0L
      }
    case avg: Average =>
      avg.child.dataType match {
        case ByteType => 1L << (53 - 7)
        case ShortType => 1L << (53 - 15)
        case IntegerType => 1L << (53 - 31)
        // Spark's DecimalAggregates rule uses a double sum for small unscaled decimals.
        case decimal: DecimalType if decimal.precision <= 11 =>
          (1L << 53) / (BigInt(10).pow(decimal.precision).toLong - 1L)
        case decimal: DecimalType => decimalReplayRows(decimal)
        case _ => 0L
      }
    // Spark lowers MEDIAN to this exact percentile after ReplaceExpressions.
    case percentile: Percentile
        if percentile.percentageExpression == Literal(0.5d) &&
          percentile.frequencyExpression == Literal(1L) =>
      percentile.child.dataType match {
        case ByteType | ShortType | IntegerType | LongType | _: DecimalType => Long.MaxValue
        case _ => 0L
      }
    case _ =>
      throw new IllegalArgumentException(
        "A materialized GROUP BY supports COUNT, SUM, AVG, MIN, MAX, and MEDIAN.")
  }

  private def decimalReplayRows(decimal: DecimalType): Long =
    BigInt(10).pow(math.min(10, DecimalType.MAX_PRECISION - decimal.precision)).toLong

  private def bindProjection(
      projects: Seq[NamedExpression],
      filters: Seq[Expression],
      relation: DataSourceV2Relation,
      source: FileStoreTable): BoundDefinition = {
    val filter = filters.reduceLeftOption(And)
    val expressions = projects ++ filter.toSeq
    validateExpressions(expressions)
    require(
      expressions.forall(!_.exists {
        case _: AttributeReference => false
        case _: Unevaluable => true
        case _ => false
      }),
      "The materialized table definition uses an expression that requires Spark plan execution."
    )
    val references = expressions.flatMap(_.references.iterator.map(_.exprId)).toSet
    val inputs = relation.output.filter(attribute => references.contains(attribute.exprId))
    val columns = inputs.map(_.name).asJava
    require(
      inputs.size == references.size && source.rowType().getFieldNames.containsAll(columns),
      "The materialized table definition can use only physical source columns."
    )

    val output = outputSchema(projects)
    val inputType = source.rowType().project(columns)
    requireBlobData(source, inputType, "source")
    val inputRow = SparkInternalRow.create(inputType)
    val predicate = filter.map(Predicate.create(_, inputs))
    predicate.foreach(_.initialize(0))
    val projection = UnsafeProjection.create(projects, inputs)
    projection.initialize(0)
    val outputRow = new SparkInternalRowWrapper(output, output.length)

    val boundProjection: Projection = (row: InternalRow) => {
      val input = inputRow.replace(row)
      if (predicate.forall(_.eval(input))) outputRow.replace(projection.apply(input)) else null
    }
    // Pruning a conjunction with a throwing expression can change which ANSI errors are seen.
    val scanPredicate = filter
      .filter(canPruneWith(_, source.partitionKeys().asScala.toSet))
      .flatMap(_ => sourcePredicate(filters, relation, source))

    BoundDefinition(
      output,
      target => {
        val refresher =
          new DataEvolutionMaterializedTableRefresh(source, target, columns, boundProjection)
        if (filter.isDefined || !target.partitionKeys().isEmpty) {
          refresher.refreshFiltered(scanPredicate.orNull)
        } else refresher.refresh()
      }
    )
  }

  private def bindJoin(
      spark: SparkSession,
      plan: LogicalPlan,
      projects: Seq[NamedExpression],
      filters: Seq[Expression],
      joinType: JoinType,
      left: DataSourceV2Relation,
      right: DataSourceV2Relation,
      a: AttributeReference,
      b: AttributeReference): BoundDefinition = {
    val (leftKey, rightKey) = if (left.outputSet.contains(a)) (a, b) else (b, a)
    require(
      left.outputSet.contains(leftKey) && right.outputSet.contains(rightKey) &&
        leftKey.dataType == rightKey.dataType && supportsNativeComparison(leftKey.dataType),
      "A materialized JOIN requires equality between two same-type physical scalar keys."
    )

    val references = (projects ++ filters ++ Seq(leftKey, rightKey))
      .flatMap(_.references.iterator.map(_.exprId))
      .toSet
    require(
      references.subsetOf((left.output ++ right.output).map(_.exprId).toSet),
      "The materialized table definition can use only physical source columns.")

    def source(
        relation: DataSourceV2Relation,
        key: AttributeReference,
        pruneWhere: Boolean,
        preservesUnmatchedRows: Boolean): DataEvolutionMaterializedJoinRefresh.Source =
      relation.table match {
        case SparkTable(table: FileStoreTable) =>
          val columns =
            relation.output.filter(a => references.contains(a.exprId)).map(_.name).asJava
          require(
            table.rowType().getFieldNames.containsAll(columns),
            "The materialized table definition can use only physical source columns.")
          requireBlobData(table, table.rowType().project(columns), "source")
          val scanPredicate = if (pruneWhere) sourcePredicate(filters, relation, table) else None
          new DataEvolutionMaterializedJoinRefresh.Source(
            table,
            columns,
            key.name,
            scanPredicate.orNull,
            preservesUnmatchedRows)
        case _ => throw new IllegalArgumentException(SelectRequirement)
      }

    // A WHERE on a null-extended side can observe which rows originally matched.
    val lhs = source(
      left,
      leftKey,
      pruneWhere = joinType != RightOuter && joinType != FullOuter,
      preservesUnmatchedRows =
        joinType == LeftOuter || joinType == FullOuter || joinType == LeftAnti
    )
    val rhs = source(
      right,
      rightKey,
      pruneWhere = joinType == Inner || joinType == RightOuter,
      preservesUnmatchedRows = joinType == RightOuter || joinType == FullOuter)
    val sourceNames = Seq(left.table, right.table).collect {
      case SparkTable(table: FileStoreTable) => table.name()
    }
    DataEvolutionMaterializedQueryRefresh.validateSourceNames(sourceNames.asJava)
    val output = outputSchema(projects)
    val query = new SparkMaterializedJoin(
      spark,
      plan,
      Seq((left, leftKey, lhs), (right, rightKey, rhs)),
      output)
    BoundDefinition(
      output,
      target => new DataEvolutionMaterializedJoinRefresh(target, lhs, rhs).refresh(query))
  }

  def sourcePredicate(
      filters: Seq[Expression],
      relation: DataSourceV2Relation,
      table: FileStoreTable): Option[PaimonPredicate] = {
    val partitionKeys = table.partitionKeys().asScala.toSet
    filters
      .flatMap(splitConjunctivePredicates)
      .filter(f => f.references.nonEmpty && f.references.subsetOf(relation.outputSet))
      .filter(canPruneWith(_, partitionKeys))
      .reduceOption(And)
      .flatMap(
        convertConditionToPaimonPredicate(
          _,
          relation.output,
          table.rowType(),
          ignorePartialFailure = true))
  }

  private def supportsNativeComparison(dataType: SparkDataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | DateType | StringType => true
    case _: DecimalType => true
    case _ => false
  }

  // String file statistics can change the order of malformed UTF-8. String partition values
  // are compared directly, and only need a losslessly converted literal.
  def supportsFileComparison(dataType: SparkDataType): Boolean =
    supportsNativeComparison(dataType) && dataType != StringType

  private def canPruneWith(filter: Expression, partitionKeys: Set[String]): Boolean =
    !filter.exists {
      case attribute: AttributeReference =>
        !supportsFileComparison(attribute.dataType) &&
        !(attribute.dataType == StringType && partitionKeys.contains(attribute.name))
      case Literal(value: UTF8String, _) => UTF8String.fromString(value.toString) != value
      case _: BinaryComparison | _: In | _: IsNull | _: IsNotNull | _: And | _: Or | _: Not |
          _: Literal =>
        false
      case _ => true
    }

  private def outputSchema(projects: Seq[NamedExpression]): StructType =
    StructType(projects.map(e => StructField(e.name, e.dataType, e.nullable)))

  private case class BoundDefinition(
      output: StructType,
      refreshData: FileStoreTable => Unit,
      stateColumns: Seq[StructField] = Nil) {

    def backingSchema: StructType = StructType(output.fields.toSeq ++ stateColumns)

    def refresh(target: FileStoreTable): Unit = {
      val targetSchema = SparkTypeUtils.fromPaimonRowType(target.rowType())
      val expected =
        StructType(targetSchema.fields.filterNot(_.name == MaterializedTableFields.SOURCE_ROW_ID))
      require(
        PaimonUtils.equalsIgnoreCompatibleNullability(backingSchema, expected),
        s"SELECT output schema ${backingSchema.toDDL} must match ${expected.toDDL} in the target table."
      )
      requireBlobData(target, target.rowType(), "target")
      refreshData(target)
    }
  }

  def isBuiltin(parts: Seq[String]): Boolean = parts match {
    case Seq(name) => FunctionRegistry.builtin.functionExists(FunctionIdentifier(name))
    case Seq(catalog, namespace, name)
        if catalog.equalsIgnoreCase("system") && namespace.equalsIgnoreCase("builtin") =>
      FunctionRegistry.builtin.functionExists(FunctionIdentifier(name))
    case _ => false
  }

  def validateExpressions(expressions: Seq[Expression]): Unit =
    validateExpressions(expressions, Set.empty)

  def validateExpressions(
      expressions: Seq[Expression],
      allowedSubqueries: Set[SubqueryExpression]): Unit = {
    require(
      expressions.forall(
        expression =>
          expression.deterministic && !expression.containsPattern(CURRENT_LIKE) &&
            !VariableReferencePattern.exists(expression.containsPattern(_)) &&
            !expression.exists {
              case subquery: SubqueryExpression => !allowedSubqueries.contains(subquery)
              case _: UserDefinedExpression => true
              // AES encryption can generate a random IV even though Catalyst marks it deterministic.
              case node => node.prettyName == "aes_encrypt"
            }),
      "The materialized table definition requires deterministic built-in expressions over source columns."
    )
  }

  private[spark] def validateAndNormalizeProperties(
      properties: Map[String, String]): Map[String, String] = {
    properties.keysIterator.foreach(validatePropertyKey)
    val tmp = Options.fromMap(properties.asJava)
    def fixed[T](option: ConfigOption[T])(expected: T): (String, String) = {
      require(
        !tmp.contains(option) || tmp.get(option) == expected,
        s"The materialized table target requires '${option.key()}' to be $expected.")
      option.key() -> expected.toString
    }

    val fixedProperties = Map(
      fixed(BUCKET)(-1),
      fixed(ROW_TRACKING_ENABLED)(true),
      fixed(DATA_EVOLUTION_ENABLED)(true),
      fixed(DELETION_VECTORS_ENABLED)(true))
    CoreOptions.setDefaultValues(tmp)
    val options = new CoreOptions(tmp)
    DataEvolutionMaterializedTableRefresh.validateTargetFileFormat(options)
    DataEvolutionMaterializedTableRefresh.validateReadOptions(options, "target")
    properties ++ fixedProperties
  }

  private def validatePropertyKey(key: String): Unit = {
    CoreOptions.validateSchemaOption(key)
    val fieldPrefix = "field."
    val vectorDimensionSuffix = ".vector-dim"
    val vectorDimension = key.startsWith(fieldPrefix) && key.endsWith(vectorDimensionSuffix) &&
      key.length > fieldPrefix.length + vectorDimensionSuffix.length
    require(
      !ForbiddenPropertyKeys.contains(key) && !key.startsWith("materialized-table.") &&
        !vectorDimension,
      s"The materialized table target does not support property '$key'."
    )
  }

  def requireBlobData(table: FileStoreTable, readType: RowType, role: String): Unit = {
    require(
      !(table.coreOptions().blobAsDescriptor() && containsBlob(readType)),
      s"The materialized table $role cannot read BLOB descriptors."
    )
  }

  private def containsBlob(dataType: DataType): Boolean = dataType.getTypeRoot match {
    case DataTypeRoot.BLOB => true
    case DataTypeRoot.ARRAY | DataTypeRoot.MAP | DataTypeRoot.MULTISET | DataTypeRoot.ROW |
        DataTypeRoot.VECTOR =>
      DataTypeChecks.getNestedTypes(dataType).asScala.exists(containsBlob)
    case _ => false
  }

  private def qualifySource(
      plan: LogicalPlan,
      catalog: String,
      namespace: Seq[String]): (LogicalPlan, Seq[Seq[String]]) = plan match {
    case filter: Filter =>
      val (child, name) = qualifySource(filter.child, catalog, namespace)
      (filter.copy(child = child), name)
    case alias: SubqueryAlias =>
      val (child, name) = qualifySource(alias.child, catalog, namespace)
      (alias.copy(child = child), name)
    case join: Join if JoinTypes.contains(join.joinType) =>
      val (left, leftNames) = qualifySource(join.left, catalog, namespace)
      val (right, rightNames) = qualifySource(join.right, catalog, namespace)
      (join.copy(left = left, right = right), leftNames ++ rightNames)
    case relation: UnresolvedRelation if !relation.isStreaming && relation.options.isEmpty =>
      val parts = relation.multipartIdentifier
      val qualified = parts.size match {
        case 1 => Seq(catalog) ++ namespace ++ parts
        case 2 => catalog +: parts
        case _ => parts
      }
      (relation.copy(multipartIdentifier = qualified), Seq(qualified))
    case _ => throw new IllegalArgumentException(SelectRequirement)
  }

  def matchesSource(
      relation: DataSourceV2Relation,
      name: Seq[String],
      resolver: Resolver): Boolean = {
    // A catalog view may expand into another table during analysis.
    val resolved = for {
      catalog <- relation.catalog
      ident <- relation.identifier
    } yield Seq(catalog.name()) ++ ident.namespace().toSeq ++ Seq(ident.name())
    resolved.exists(
      parts =>
        parts.size == name.size && parts.zip(name).forall {
          case (actual, expected) => resolver(actual, expected)
        })
  }

}
