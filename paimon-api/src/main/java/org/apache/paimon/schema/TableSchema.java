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

package org.apache.paimon.schema;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.StringUtils;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.paimon.CoreOptions.BUCKET_KEY;
import static org.apache.paimon.types.BlobType.fieldNamesInBlobFile;
import static org.apache.paimon.types.VectorType.fieldNamesInVectorFile;

/**
 * Schema of a table. Unlike schema, it has more information than {@link Schema}, including schemaId
 * and fieldId.
 */
public class TableSchema implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final int PAIMON_07_VERSION = 1;
    public static final int PAIMON_08_VERSION = 2;
    public static final int CURRENT_VERSION = 3;

    // version of schema for paimon
    private final int version;

    private final long id;

    private final List<DataField> fields;

    /** Not available from fields, as some fields may have been deleted. */
    private final int highestFieldId;

    private final List<String> partitionKeys;

    private final List<String> primaryKeys;

    private final List<String> bucketKeys;

    private final int numBucket;

    private final Map<String, String> options;

    private final @Nullable String comment;

    private final long timeMillis;

    private final @Nullable Long statsCompatibleFromSchemaId;

    public TableSchema(
            long id,
            List<DataField> fields,
            int highestFieldId,
            List<String> partitionKeys,
            List<String> primaryKeys,
            Map<String, String> options,
            @Nullable String comment) {
        this(
                CURRENT_VERSION,
                id,
                fields,
                highestFieldId,
                partitionKeys,
                primaryKeys,
                options,
                comment,
                System.currentTimeMillis());
    }

    public TableSchema(
            int version,
            long id,
            List<DataField> fields,
            int highestFieldId,
            List<String> partitionKeys,
            List<String> primaryKeys,
            Map<String, String> options,
            @Nullable String comment,
            long timeMillis) {
        this(
                version,
                id,
                fields,
                highestFieldId,
                partitionKeys,
                primaryKeys,
                options,
                comment,
                timeMillis,
                null);
    }

    public TableSchema(
            int version,
            long id,
            List<DataField> fields,
            int highestFieldId,
            List<String> partitionKeys,
            List<String> primaryKeys,
            Map<String, String> options,
            @Nullable String comment,
            long timeMillis,
            @Nullable Long statsCompatibleFromSchemaId) {
        this.version = version;
        this.id = id;
        this.fields = Collections.unmodifiableList(new ArrayList<>(fields));
        this.highestFieldId = highestFieldId;
        this.partitionKeys = partitionKeys;
        this.primaryKeys = primaryKeys;
        this.options = options;
        this.comment = comment;
        this.timeMillis = timeMillis;
        this.statsCompatibleFromSchemaId =
                statsCompatibleFromSchemaId != null
                                && statsCompatibleFromSchemaId >= 0
                                && statsCompatibleFromSchemaId < id
                        ? statsCompatibleFromSchemaId
                        : null;

        // try to trim to validate primary keys
        trimmedPrimaryKeys();

        // try to validate and initialize the bucket keys
        List<String> tmpBucketKeys = originalBucketKeys();
        if (tmpBucketKeys.isEmpty()) {
            tmpBucketKeys = trimmedPrimaryKeys();
        }
        bucketKeys = tmpBucketKeys;
        numBucket = CoreOptions.fromMap(options).bucket();
    }

    public int version() {
        return version;
    }

    public long id() {
        return id;
    }

    public List<DataField> fields() {
        return fields;
    }

    public List<String> fieldNames() {
        return fields.stream().map(DataField::name).collect(Collectors.toList());
    }

    public Map<String, DataField> nameToFieldMap() {
        return fields.stream()
                .collect(Collectors.toMap(DataField::name, field -> field, (a, b) -> b));
    }

    public Map<Integer, DataField> idToFieldMap() {
        return fields.stream()
                .collect(Collectors.toMap(DataField::id, field -> field, (a, b) -> b));
    }

    public int highestFieldId() {
        return highestFieldId;
    }

    public List<String> partitionKeys() {
        return partitionKeys;
    }

    public List<String> primaryKeys() {
        return primaryKeys;
    }

    public List<String> trimmedPrimaryKeys() {
        if (!primaryKeys.isEmpty()) {
            List<String> adjusted =
                    primaryKeys.stream()
                            .filter(pk -> !partitionKeys.contains(pk))
                            .collect(Collectors.toList());

            Preconditions.checkState(
                    !adjusted.isEmpty(),
                    String.format(
                            "Primary key constraint %s should not be same with partition fields %s,"
                                    + " this will result in only one record in a partition",
                            primaryKeys, partitionKeys));

            return adjusted;
        }

        return primaryKeys;
    }

    public Map<String, String> options() {
        return options;
    }

    public int numBuckets() {
        return numBucket;
    }

    public List<String> bucketKeys() {
        return bucketKeys;
    }

    public boolean crossPartitionUpdate() {
        if (primaryKeys.isEmpty() || partitionKeys.isEmpty()) {
            return false;
        }

        return notContainsAll(primaryKeys, partitionKeys);
    }

    /** Original bucket keys, maybe empty. */
    private List<String> originalBucketKeys() {
        String key = options.get(BUCKET_KEY.key());
        if (StringUtils.isNullOrWhitespaceOnly(key)) {
            return Collections.emptyList();
        }
        List<String> bucketKeys =
                Arrays.stream(key.split(","))
                        .map(String::trim)
                        .filter(s -> !s.isEmpty())
                        .collect(Collectors.toList());
        if (notContainsAll(fieldNames(), bucketKeys)) {
            throw new RuntimeException(
                    String.format(
                            "Field names %s should contains all bucket keys %s.",
                            fieldNames(), bucketKeys));
        }
        if (bucketKeys.stream().anyMatch(partitionKeys::contains)) {
            throw new RuntimeException(
                    String.format(
                            "Bucket keys %s should not in partition keys %s.",
                            bucketKeys, partitionKeys));
        }
        if (!primaryKeys.isEmpty()) {
            if (notContainsAll(primaryKeys, bucketKeys)) {
                throw new RuntimeException(
                        String.format(
                                "Primary keys %s should contains all bucket keys %s.",
                                primaryKeys, bucketKeys));
            }
        }
        return bucketKeys;
    }

    private boolean notContainsAll(List<String> all, List<String> contains) {
        return !new HashSet<>(all).containsAll(new HashSet<>(contains));
    }

    public @Nullable String comment() {
        return comment;
    }

    public long timeMillis() {
        return timeMillis;
    }

    /**
     * Earliest schema ID whose table statistics remain compatible with this schema. Defaults to
     * {@link #id()} when unset.
     */
    public long statsCompatibleFromSchemaId() {
        return statsCompatibleFromSchemaId == null ? id : statsCompatibleFromSchemaId;
    }

    public TableSchema withStatsCompatibleFromSchemaId(@Nullable Long statsCompatibleFromSchemaId) {
        return new TableSchema(
                version,
                id,
                fields,
                highestFieldId,
                partitionKeys,
                primaryKeys,
                options,
                comment,
                timeMillis,
                statsCompatibleFromSchemaId);
    }

    public RowType logicalRowType() {
        return new RowType(fields);
    }

    public RowType logicalPartitionType() {
        return projectedLogicalRowType(partitionKeys);
    }

    public RowType logicalBucketKeyType() {
        return projectedLogicalRowType(bucketKeys());
    }

    public RowType logicalTrimmedPrimaryKeysType() {
        return projectedLogicalRowType(trimmedPrimaryKeys());
    }

    public RowType logicalPrimaryKeysType() {
        return projectedLogicalRowType(primaryKeys());
    }

    public List<DataField> primaryKeysFields() {
        return projectedDataFields(primaryKeys());
    }

    public List<DataField> trimmedPrimaryKeysFields() {
        return projectedDataFields(trimmedPrimaryKeys());
    }

    public int[] projection(List<String> projectedFieldNames) {
        List<String> fieldNames = fieldNames();
        return projectedFieldNames.stream().mapToInt(fieldNames::indexOf).toArray();
    }

    public TableSchema project(@Nullable List<String> writeCols) {
        if (writeCols == null) {
            return this;
        }

        RowType rowType = new RowType(fields);
        List<DataField> projectedFields =
                new CoreOptions(options).dataEvolutionNestedFieldEnabled()
                        ? rowType.projectByPaths(writeCols).getFields()
                        : rowType.project(writeCols).getFields();
        return copy(projectedFields);
    }

    public TableSchema dataFileSchema(@Nullable List<String> writeCols) {
        if (writeCols != null) {
            return project(writeCols);
        }

        // A null write-cols value normally means the full schema. For data-evolution tables with
        // dedicated BLOB or vector files, however, a schema which enables the compact metadata can
        // omit the redundant list when a normal file contains every non-dedicated field. Dedicated
        // files always keep their explicit write columns. Checking the schema option preserves the
        // legacy meaning for older schema versions which used null for a true full-schema file.
        CoreOptions coreOptions = CoreOptions.fromMap(options);
        if (!coreOptions.dataEvolutionEnabled()
                || !coreOptions.dataEvolutionWriteColsOptimizationEnabled()) {
            return this;
        }
        RowType rowType = new RowType(fields);
        Set<String> dedicatedFields =
                new HashSet<>(fieldNamesInBlobFile(rowType, coreOptions.blobInlineField()));
        dedicatedFields.addAll(fieldNamesInVectorFile(rowType, coreOptions.withVectorFormat()));
        if (dedicatedFields.isEmpty()) {
            return this;
        }

        List<DataField> nonDedicatedFields =
                fields.stream()
                        .filter(field -> !dedicatedFields.contains(field.name()))
                        .collect(Collectors.toList());
        return copy(nonDedicatedFields);
    }

    public TableSchema copy(List<DataField> projectedFields) {
        return new TableSchema(
                version,
                id,
                projectedFields,
                highestFieldId,
                partitionKeys,
                primaryKeys,
                options,
                comment,
                timeMillis);
    }

    private List<DataField> projectedDataFields(List<String> projectedFieldNames) {
        List<String> fieldNames = fieldNames();
        return projectedFieldNames.stream()
                .map(
                        k -> {
                            return !fieldNames.contains(k)
                                    ? null
                                    : fields.get(fieldNames.indexOf(k));
                        })
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
    }

    public RowType projectedLogicalRowType(List<String> projectedFieldNames) {
        return new RowType(projectedDataFields(projectedFieldNames));
    }

    public TableSchema copy(Map<String, String> newOptions) {
        return new TableSchema(
                version,
                id,
                fields,
                highestFieldId,
                partitionKeys,
                primaryKeys,
                newOptions,
                comment,
                timeMillis,
                Objects.equals(options, newOptions) ? statsCompatibleFromSchemaId : null);
    }

    @Override
    public String toString() {
        return JsonSerdeUtil.toJson(this);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        TableSchema tableSchema = (TableSchema) o;
        return version == tableSchema.version
                && Objects.equals(fields, tableSchema.fields)
                && Objects.equals(partitionKeys, tableSchema.partitionKeys)
                && Objects.equals(primaryKeys, tableSchema.primaryKeys)
                && Objects.equals(options, tableSchema.options)
                && Objects.equals(comment, tableSchema.comment)
                && timeMillis == tableSchema.timeMillis
                && Objects.equals(
                        statsCompatibleFromSchemaId, tableSchema.statsCompatibleFromSchemaId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                version,
                fields,
                partitionKeys,
                primaryKeys,
                options,
                comment,
                timeMillis,
                statsCompatibleFromSchemaId);
    }

    public static List<DataField> newFields(RowType rowType) {
        return rowType.getFields();
    }

    public Schema toSchema() {
        return new Schema(fields, partitionKeys, primaryKeys, options, comment);
    }

    // =================== Utils for reading =========================

    public static TableSchema fromJson(String json) {
        return JsonSerdeUtil.fromJson(json, TableSchema.class);
    }

    public static TableSchema create(long schemaId, Schema schema) {
        List<DataField> fields = schema.fields();
        List<String> partitionKeys = schema.partitionKeys();
        List<String> primaryKeys = schema.primaryKeys();
        Map<String, String> options = schema.options();
        int highestFieldId = RowType.currentHighestFieldId(fields);

        return new TableSchema(
                schemaId,
                fields,
                highestFieldId,
                partitionKeys,
                primaryKeys,
                options,
                schema.comment());
    }
}
