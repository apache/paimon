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
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.DelegateCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.hive.HiveCatalog;
import org.apache.paimon.hive.clone.HiveCloneSchemaOperator;
import org.apache.paimon.hive.clone.HiveCloneUtils;
import org.apache.paimon.hive.clone.HivePartitionFiles;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFileMetaSerializer;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.spark.clone.CopyHiveFilesFunction;
import org.apache.paimon.spark.clone.CopyHiveFilesJob;
import org.apache.paimon.spark.clone.HiveCloneFile;
import org.apache.paimon.spark.utils.SparkProcedureUtils;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.ParameterUtils;
import org.apache.paimon.utils.SerializationUtils;
import org.apache.paimon.utils.StringUtils;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import scala.Tuple2;

import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.spark.sql.types.DataTypes.BooleanType;
import static org.apache.spark.sql.types.DataTypes.IntegerType;
import static org.apache.spark.sql.types.DataTypes.StringType;

/**
 * Clones a Hive table into a Paimon table by copying its data files as they are. The files are
 * copied by the executors of Spark. As in the Flink clone, the target is created if it does not
 * exist, and only the partitions which receive files are replaced.
 *
 * <pre><code>
 *  CALL sys.clone(
 *      database => 'db',
 *      `table` => 'tbl',
 *      catalog_conf => 'metastore=hive;uri=thrift://localhost:9083',
 *      target_database => 'target_db',
 *      target_table => 'target_tbl',
 *      target_catalog_conf => 'warehouse=hdfs:///paimon-warehouse',
 *      copy_files => true,
 *      recursive_listing => false,
 *      parallelism => 16,
 *      where => "dt = '2026-01-01'")
 * </code></pre>
 */
public class CloneProcedure extends BaseProcedure {

    private static final ProcedureParameter[] PARAMETERS =
            new ProcedureParameter[] {
                ProcedureParameter.required("database", StringType),
                ProcedureParameter.required("table", StringType),
                ProcedureParameter.required("catalog_conf", StringType),
                ProcedureParameter.required("target_database", StringType),
                ProcedureParameter.required("target_table", StringType),
                ProcedureParameter.required("target_catalog_conf", StringType),
                ProcedureParameter.optional("copy_files", BooleanType),
                ProcedureParameter.optional("recursive_listing", BooleanType),
                ProcedureParameter.optional("parallelism", IntegerType),
                ProcedureParameter.optional("where", StringType)
            };

    private static final StructType OUTPUT_TYPE =
            new StructType(
                    new StructField[] {
                        new StructField("result", DataTypes.BooleanType, true, Metadata.empty())
                    });

    protected CloneProcedure(TableCatalog tableCatalog) {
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
        Identifier source = Identifier.create(args.getString(0), args.getString(1));
        Map<String, String> sourceCatalogConfig = parseCatalogConfig(args.getString(2));
        Identifier target = Identifier.create(args.getString(3), args.getString(4));
        Map<String, String> targetCatalogConfig = parseCatalogConfig(args.getString(5));
        boolean copyFiles = !args.isNullAt(6) && args.getBoolean(6);
        boolean recursiveListing = !args.isNullAt(7) && args.getBoolean(7);
        Integer parallelism = args.isNullAt(8) ? null : args.getInt(8);
        String where = args.isNullAt(9) ? null : args.getString(9);

        checkArgument(
                copyFiles,
                "Parameter 'copy_files' must be true: this procedure clones by copying the data "
                        + "files as they are.");
        checkArgument(
                parallelism == null || parallelism > 0,
                "Parameter 'parallelism' must be positive, but is %s.",
                parallelism);

        try (Catalog sourceCatalog = createCatalog(sourceCatalogConfig);
                Catalog targetCatalog = createCatalog(targetCatalogConfig)) {
            Catalog rootCatalog = DelegateCatalog.rootCatalog(sourceCatalog);
            checkArgument(
                    rootCatalog instanceof HiveCatalog,
                    "Only clone from a Hive catalog is supported, but the source catalog is %s.",
                    rootCatalog.getClass().getName());
            HiveCatalog hiveCatalog = (HiveCatalog) rootCatalog;

            HiveCloneUtils.checkCopyFilesSupported(hiveCatalog, Collections.singletonList(source));
            // no preferred file format, and an existing target is cloned into, like in Flink
            HiveCloneSchemaOperator schemaOperator =
                    new HiveCloneSchemaOperator(hiveCatalog, targetCatalog, null, true, copyFiles);
            // an invalid where must not leave a new database or table behind
            PartitionPredicate predicate =
                    SparkProcedureUtils.convertToPartitionPredicate(
                            where, schemaOperator.partitionType(source, target), spark());
            schemaOperator.execute(source, target);

            FileStoreTable targetTable = (FileStoreTable) targetCatalog.getTable(target);
            List<HivePartitionFiles> partitions =
                    HiveCloneUtils.listFiles(
                            hiveCatalog,
                            source,
                            targetTable.schema().logicalPartitionType(),
                            HiveCloneUtils.defaultPartitionName(hiveCatalog),
                            predicate,
                            recursiveListing);
            List<HiveCloneFile> files = HiveCloneFile.fromPartitions(partitions);

            if (!files.isEmpty()) {
                int slices =
                        parallelism != null
                                ? Math.min(files.size(), parallelism)
                                : SparkProcedureUtils.readParallelism(files, spark());
                String cloneId = UUID.randomUUID().toString();
                Set<BinaryRow> touchedPartitions =
                        partitions.stream()
                                .map(HivePartitionFiles::partition)
                                .collect(Collectors.toSet());
                // a failure before the commit deletes the files of the clone, also those of a task
                // whose result Spark has rejected. After the commit has started, its files may be
                // referenced, so they stay.
                List<Tuple2<byte[], byte[]>> copied =
                        CopyHiveFilesJob.run(
                                spark().sparkContext(),
                                files,
                                slices,
                                new CopyHiveFilesFunction(
                                        hiveCatalog.fileIO(), targetTable, cloneId),
                                () -> deleteFilesOfClone(targetTable, cloneId, touchedPartitions));
                HiveCloneUtils.commitFiles(targetTable, byPartition(copied));
            }
            return new InternalRow[] {newInternalRow(true)};
        } catch (Exception e) {
            throw new RuntimeException(
                    "Call clone error: failed to clone "
                            + source.getFullName()
                            + " to "
                            + target.getFullName()
                            + ": "
                            + e.getMessage(),
                    e);
        }
    }

    private Catalog createCatalog(Map<String, String> config) {
        return CatalogFactory.createCatalog(
                CatalogContext.create(
                        Options.fromMap(config), spark().sessionState().newHadoopConf()));
    }

    private static void deleteFilesOfClone(
            FileStoreTable table, String cloneId, Set<BinaryRow> partitions) {
        try {
            HiveCloneUtils.deleteFilesOfClone(table, cloneId, partitions);
        } catch (Exception e) {
            throw new RuntimeException("Failed to delete the copied files of a failed clone", e);
        }
    }

    private static Map<BinaryRow, List<DataFileMeta>> byPartition(
            List<Tuple2<byte[], byte[]>> copied) throws Exception {
        DataFileMetaSerializer serializer = new DataFileMetaSerializer();
        Map<BinaryRow, List<DataFileMeta>> result = new HashMap<>();
        for (Tuple2<byte[], byte[]> file : copied) {
            result.computeIfAbsent(
                            SerializationUtils.deserializeBinaryRow(file._1()),
                            k -> new ArrayList<>())
                    .add(serializer.deserializeFromBytes(file._2()));
        }
        return result;
    }

    private static Map<String, String> parseCatalogConfig(String config) {
        Map<String, String> result = new HashMap<>();
        if (!StringUtils.isNullOrWhitespaceOnly(config)) {
            for (String keyValue : config.split(";")) {
                ParameterUtils.parseKeyValueString(result, keyValue);
            }
        }
        return result;
    }

    public static ProcedureBuilder builder() {
        return new Builder<CloneProcedure>() {
            @Override
            public CloneProcedure doBuild() {
                return new CloneProcedure(tableCatalog());
            }
        };
    }

    @Override
    public String description() {
        return "CloneProcedure";
    }
}
