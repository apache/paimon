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

package org.apache.paimon.spark.procedure;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.operation.CleanOrphanFilesResult;
import org.apache.paimon.operation.LocalOrphanFilesClean;
import org.apache.paimon.operation.OrphanFilesClean;
import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.FieldTransform;
import org.apache.paimon.predicate.IsNotNull;
import org.apache.paimon.predicate.IsNull;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.spark.catalog.WithPaimonCatalog;
import org.apache.paimon.spark.catalyst.analysis.expressions.ExpressionUtils;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Preconditions;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Locale;

import scala.Option;

import static org.apache.spark.sql.types.DataTypes.BooleanType;
import static org.apache.spark.sql.types.DataTypes.IntegerType;
import static org.apache.spark.sql.types.DataTypes.LongType;
import static org.apache.spark.sql.types.DataTypes.StringType;

/**
 * Remove orphan files procedure. Usage:
 *
 * <pre><code>
 *  CALL sys.remove_orphan_files(table => 'tableId', [older_than => '2023-10-31 12:00:00'])
 *
 *  CALL sys.remove_orphan_files(table => 'databaseName.*', [older_than => '2023-10-31 12:00:00'])
 * </code></pre>
 */
public class RemoveOrphanFilesProcedure extends BaseProcedure {

    private static final Logger LOG =
            LoggerFactory.getLogger(RemoveOrphanFilesProcedure.class.getName());

    private static final ProcedureParameter[] PARAMETERS =
            new ProcedureParameter[] {
                ProcedureParameter.required("table", StringType),
                ProcedureParameter.optional("older_than", StringType),
                ProcedureParameter.optional("dry_run", BooleanType),
                ProcedureParameter.optional("parallelism", IntegerType),
                ProcedureParameter.optional("mode", StringType),
                ProcedureParameter.optional("where", StringType)
            };

    private static final StructType OUTPUT_TYPE =
            new StructType(
                    new StructField[] {
                        new StructField("deletedFileCount", LongType, true, Metadata.empty()),
                        new StructField(
                                "deletedFileTotalLenInBytes", LongType, true, Metadata.empty())
                    });

    private RemoveOrphanFilesProcedure(TableCatalog tableCatalog) {
        super(tableCatalog);
    }

    @Override
    public ProcedureParameter[] parameters() {
        return PARAMETERS;
    }

    @Override
    public StructType outputType() {
        return OUTPUT_TYPE;
    }

    @Override
    public InternalRow[] call(InternalRow args) {
        org.apache.paimon.catalog.Identifier identifier;
        String tableId = args.getString(0);
        String olderThan = args.isNullAt(1) ? null : args.getString(1);
        boolean dryRun = !args.isNullAt(2) && args.getBoolean(2);
        Integer parallelism = args.isNullAt(3) ? null : args.getInt(3);

        Preconditions.checkArgument(
                tableId != null && !tableId.isEmpty(),
                "Cannot handle an empty tableId for argument %s",
                PARAMETERS[0].name());

        if (tableId.endsWith(".*")) {
            identifier = org.apache.paimon.catalog.Identifier.fromString(tableId);
        } else {
            identifier =
                    org.apache.paimon.catalog.Identifier.fromString(
                            toIdentifier(args.getString(0), PARAMETERS[0].name()).toString());
        }
        LOG.info("identifier is {}.", identifier);

        Catalog catalog = ((WithPaimonCatalog) tableCatalog()).paimonCatalog();
        String mode = args.isNullAt(4) ? "DISTRIBUTED" : args.getString(4);
        Predicate partitionFilter = null;
        if (!args.isNullAt(5)) {
            String where = args.getString(5);
            Preconditions.checkArgument(!where.trim().isEmpty(), "where must not be empty.");
            Preconditions.checkArgument(
                    !"*".equals(identifier.getTableName()), "where only supports a single table.");
            org.apache.spark.sql.connector.catalog.Identifier sparkIdentifier =
                    toIdentifier(tableId, PARAMETERS[0].name());
            org.apache.paimon.table.Table table = loadSparkTable(sparkIdentifier).getTable();
            Preconditions.checkArgument(
                    table instanceof FileStoreTable && !table.partitionKeys().isEmpty(),
                    "where requires a partitioned FileStoreTable.");
            DataSourceV2Relation relation = createRelation(sparkIdentifier);
            Expression condition = ExpressionUtils.resolveFilter(spark(), relation, where);
            Preconditions.checkArgument(
                    condition.deterministic()
                            && condition.dataType().equals(BooleanType)
                            && ExpressionUtils.isValidPredicate(
                                    spark(),
                                    condition,
                                    table.partitionKeys().toArray(new String[0])),
                    "Only deterministic partition predicates are supported for where: %s",
                    where);
            RowType partitionType = ((FileStoreTable) table).schema().logicalPartitionType();
            Option<Predicate> converted =
                    ExpressionUtils.convertConditionToPaimonPredicate(
                            condition, ((LogicalPlan) relation).output(), partitionType, false);
            Preconditions.checkArgument(
                    converted.isDefined(),
                    "Cannot translate where to a partition predicate: %s",
                    where);
            partitionFilter = converted.get();
            validateTimestampPrecision(partitionFilter, partitionType);
        }

        CleanOrphanFilesResult cleanOrphanFilesResult;
        try {
            switch (mode.toUpperCase(Locale.ROOT)) {
                case "LOCAL":
                    cleanOrphanFilesResult =
                            LocalOrphanFilesClean.executeDatabaseOrphanFiles(
                                    catalog,
                                    identifier.getDatabaseName(),
                                    identifier.getTableName(),
                                    OrphanFilesClean.olderThanMillis(olderThan),
                                    parallelism,
                                    dryRun,
                                    partitionFilter);
                    break;
                case "DISTRIBUTED":
                    cleanOrphanFilesResult =
                            SparkOrphanFilesClean.executeDatabaseOrphanFiles(
                                    catalog,
                                    identifier.getDatabaseName(),
                                    identifier.getTableName(),
                                    OrphanFilesClean.olderThanMillis(olderThan),
                                    parallelism,
                                    dryRun,
                                    partitionFilter);
                    break;
                default:
                    throw new IllegalArgumentException(
                            "Unknown mode: "
                                    + mode
                                    + ". Only 'DISTRIBUTED' and 'LOCAL' are supported.");
            }

            return new InternalRow[] {
                newInternalRow(
                        cleanOrphanFilesResult.getDeletedFileCount(),
                        cleanOrphanFilesResult.getDeletedFileTotalLenInBytes())
            };
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Spark exposes timestamps in microseconds, while physical partitions retain the storage
     * precision. Cleanup has no Spark residual filter to correct storage comparisons, and an
     * equality literal can represent multiple physical directories. Reject these value predicates
     * until they can be translated to equivalent microsecond intervals.
     */
    private static void validateTimestampPrecision(Predicate predicate, RowType partitionType) {
        if (predicate instanceof CompoundPredicate) {
            for (Predicate child : ((CompoundPredicate) predicate).children()) {
                validateTimestampPrecision(child, partitionType);
            }
        } else if (predicate instanceof LeafPredicate) {
            LeafPredicate leaf = (LeafPredicate) predicate;
            if (leaf.transform() instanceof FieldTransform
                    && (leaf.function() instanceof IsNull
                            || leaf.function() instanceof IsNotNull)) {
                return;
            }
            for (String name : leaf.fieldNames()) {
                DataType type = partitionType.getField(name).type();
                Preconditions.checkArgument(
                        !type.is(DataTypeFamily.TIMESTAMP)
                                || DataTypeChecks.getPrecision(type) <= 6,
                        "where cannot compare timestamp partition values with precision greater than 6 "
                                + "(column '%s', type %s). Spark exposes these values in microseconds. "
                                + "Use IS NULL/IS NOT NULL or filter other partition columns.",
                        name,
                        type);
            }
        }
    }

    public static ProcedureBuilder builder() {
        return new BaseProcedure.Builder<RemoveOrphanFilesProcedure>() {
            @Override
            public RemoveOrphanFilesProcedure doBuild() {
                return new RemoveOrphanFilesProcedure(tableCatalog());
            }
        };
    }

    @Override
    public String description() {
        return "RemoveOrphanFilesProcedure";
    }
}
