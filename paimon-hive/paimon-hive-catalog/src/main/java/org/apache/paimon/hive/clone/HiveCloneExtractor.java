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

package org.apache.paimon.hive.clone;

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.client.ClientPool;
import org.apache.paimon.factories.FactoryUtil;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.types.RowType;

import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.thrift.TException;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Map;

/** An interface for hive clone schema and files extractor. */
public interface HiveCloneExtractor {

    boolean matches(Table table);

    List<FieldSchema> extractSchema(
            IMetaStoreClient client, Table hiveTable, String database, String table)
            throws Exception;

    /** Borrows a client for the duration of schema extraction. */
    default List<FieldSchema> extractSchema(
            ClientPool<IMetaStoreClient, TException> clients,
            Table hiveTable,
            String database,
            String table)
            throws Exception {
        return HiveCloneUtils.runExtractor(
                clients, client -> extractSchema(client, hiveTable, database, table));
    }

    List<HivePartitionFiles> extractFiles(
            Map<String, String> catalogOptions,
            IMetaStoreClient client,
            Table table,
            FileIO fileIO,
            Identifier identifier,
            RowType partitionRowType,
            String defaultPartitionName,
            @Nullable PartitionPredicate predicate)
            throws Exception;

    /**
     * Same as {@link #extractFiles(Map, IMetaStoreClient, Table, FileIO, Identifier, RowType,
     * String, PartitionPredicate)}, optionally listing the files of each partition recursively.
     * Extractors that cannot list recursively reject the request.
     */
    default List<HivePartitionFiles> extractFiles(
            Map<String, String> catalogOptions,
            IMetaStoreClient client,
            Table table,
            FileIO fileIO,
            Identifier identifier,
            RowType partitionRowType,
            String defaultPartitionName,
            @Nullable PartitionPredicate predicate,
            boolean recursive)
            throws Exception {
        if (recursive) {
            throw new UnsupportedOperationException(
                    getClass().getSimpleName() + " does not support recursive file listing.");
        }
        return extractFiles(
                catalogOptions,
                client,
                table,
                fileIO,
                identifier,
                partitionRowType,
                defaultPartitionName,
                predicate);
    }

    default List<HivePartitionFiles> extractFiles(
            Map<String, String> catalogOptions,
            ClientPool<IMetaStoreClient, TException> clients,
            Table table,
            FileIO fileIO,
            Identifier identifier,
            RowType partitionRowType,
            String defaultPartitionName,
            @Nullable PartitionPredicate predicate)
            throws Exception {
        return extractFiles(
                catalogOptions,
                clients,
                table,
                fileIO,
                identifier,
                partitionRowType,
                defaultPartitionName,
                predicate,
                false);
    }

    /**
     * Borrows a client for the entire call to the original extractor. Override this method to
     * release the client before listing files.
     */
    default List<HivePartitionFiles> extractFiles(
            Map<String, String> catalogOptions,
            ClientPool<IMetaStoreClient, TException> clients,
            Table table,
            FileIO fileIO,
            Identifier identifier,
            RowType partitionRowType,
            String defaultPartitionName,
            @Nullable PartitionPredicate predicate,
            boolean recursive)
            throws Exception {
        return HiveCloneUtils.runExtractor(
                clients,
                client ->
                        extractFiles(
                                catalogOptions,
                                client,
                                table,
                                fileIO,
                                identifier,
                                partitionRowType,
                                defaultPartitionName,
                                predicate,
                                recursive));
    }

    List<String> extractPartitionKeys(Table table);

    Map<String, String> extractOptions(Table table);

    /**
     * Same as {@link #extractOptions(Table)}, optionally for copying the data files as they are
     * instead of reading and rewriting their rows. Extractors that cannot copy files reject the
     * request.
     */
    default Map<String, String> extractOptions(Table table, boolean copyFiles) {
        if (copyFiles) {
            throw new UnsupportedOperationException(
                    getClass().getSimpleName() + " does not support copying data files.");
        }
        return extractOptions(table);
    }

    boolean supportCloneSplits(String format);

    List<HiveCloneExtractor> EXTRACTORS =
            FactoryUtil.discoverFactories(
                    HiveCloneExtractor.class.getClassLoader(), HiveCloneExtractor.class);

    static HiveCloneExtractor getExtractor(Table table) {
        for (HiveCloneExtractor extractor : EXTRACTORS) {
            if (extractor.matches(table)) {
                return extractor;
            }
        }
        return HiveTableCloneExtractor.INSTANCE;
    }
}
