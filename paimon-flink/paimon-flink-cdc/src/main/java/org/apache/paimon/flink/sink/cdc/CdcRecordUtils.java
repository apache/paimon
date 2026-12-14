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

package org.apache.paimon.flink.sink.cdc;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.mergetree.compact.PartialUpdateMergeFunction;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.utils.TypeUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.nio.charset.Charset;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/** Utils for {@link CdcRecord}. */
public class CdcRecordUtils {

    private static final Logger LOG = LoggerFactory.getLogger(CdcRecordUtils.class);

    /**
     * Project {@code fields} to a {@link GenericRow}. The fields of row are specified by the given
     * {@code dataFields} and its {@link RowKind} will always be {@link RowKind#INSERT}.
     *
     * <p>NOTE: This method will always return a {@link GenericRow} even if some keys of {@code
     * fields} are not in {@code dataFields}. If you want to make sure all field names of {@code
     * dataFields} existed in keys of {@code fields}, use {@link CdcRecordUtils#toGenericRow}
     * instead.
     *
     * @param dataFields {@link DataField}s of the converted {@link GenericRow}.
     * @return the projected {@link GenericRow}.
     */
    public static GenericRow projectAsInsert(CdcRecord record, List<DataField> dataFields) {
        GenericRow genericRow = new GenericRow(dataFields.size());
        for (int i = 0; i < dataFields.size(); i++) {
            DataField dataField = dataFields.get(i);
            String fieldValue = record.data().get(dataField.name());
            if (fieldValue != null) {
                genericRow.setField(
                        i, castFieldValue(record, dataField.name(), fieldValue, dataField.type()));
            }
        }
        return genericRow;
    }

    /**
     * Convert {@code fields} to a {@link GenericRow}. The fields of row are specified by the given
     * {@code dataFields} and its {@link RowKind} is determined by {@code kind} of this {@link
     * CdcRecord}.
     *
     * <p>NOTE: This method requires all field names of {@code dataFields} existed in keys of {@code
     * fields}. If you only want to convert some {@code fields}, use {@link
     * CdcRecordUtils#projectAsInsert} instead.
     *
     * @param dataFields {@link DataField}s of the converted {@link GenericRow}.
     * @param logCorruptRecord whether to log data during conversion error
     * @return if all field names of {@code dataFields} existed in keys of {@code fields} and all
     *     values of {@code fields} can be correctly converted to the specified type, an {@code
     *     Optional#of(GenericRow)} will be returned, otherwise an {@code Optional#empty()} will be
     *     returned
     */
    public static Optional<GenericRow> toGenericRow(
            CdcRecord record, List<DataField> dataFields, boolean logCorruptRecord) {
        GenericRow genericRow = new GenericRow(record.kind(), dataFields.size());
        List<String> fieldNames =
                dataFields.stream().map(DataField::name).collect(Collectors.toList());

        for (Map.Entry<String, String> field : record.data().entrySet()) {
            String key = field.getKey();
            String value = field.getValue();

            int idx = fieldNames.indexOf(key);
            if (idx < 0) {
                LOG.info("Field '{}' not found. Waiting for schema update.", key);
                return Optional.empty();
            }

            if (value == null) {
                continue;
            }

            DataType type = dataFields.get(idx).type();
            try {
                genericRow.setField(idx, castFieldValue(record, key, value, type));
            } catch (Exception e) {
                LOG.info(
                        "Failed to convert field '{}' value {} to type {}. Waiting for schema update.",
                        key,
                        logCorruptRecord ? value : "<redacted>",
                        type,
                        e);
                return Optional.empty();
            }
        }
        return Optional.of(genericRow);
    }

    private static Object castFieldValue(
            CdcRecord record, String fieldName, String value, DataType type) {
        if (record.base64EncodedFields().contains(fieldName)) {
            byte[] bytes = Base64.getDecoder().decode(value);
            if (type.getTypeRoot() == DataTypeRoot.BINARY
                    || type.getTypeRoot() == DataTypeRoot.VARBINARY) {
                int length = DataTypeChecks.getLength(type);
                if (bytes.length > length) {
                    throw new IllegalArgumentException(
                            String.format(
                                    "Length of type %s is %d, but casting result has a length of %d",
                                    type, length, bytes.length));
                }
                return bytes;
            }
            // Preserve the previous text conversion when an existing target column is not binary.
            value = new String(bytes, Charset.defaultCharset());
        }
        return TypeUtils.castFromCdcValueString(value, type);
    }

    public static CdcRecord fromGenericRow(GenericRow row, List<String> fieldNames) {
        Map<String, String> data = new HashMap<>();
        for (int i = 0; i < row.getFieldCount(); i++) {
            Object field = row.getField(i);
            if (field != null) {
                data.put(fieldNames.get(i), field.toString());
            }
        }

        return new CdcRecord(row.getRowKind(), data);
    }

    /**
     * Fails a retraction to a primary-key table when the record carries only part of the row (see
     * {@link CdcRecord#withKnownFields}) and the table needs another field to apply it. Such a
     * retraction would be committed and leave the stored row in place. With {@code
     * changelog-producer = input} it would also reach the changelog with NULL values. Tables with
     * {@code ignore-delete} drop retractions before writing them, so they accept it.
     */
    public static void checkPartialRetraction(CdcRecord record, FileStoreTable table) {
        Set<String> knownFields = record.knownFields();
        if (knownFields == null || !record.kind().isRetract() || table.primaryKeys().isEmpty()) {
            return;
        }
        CoreOptions options = table.coreOptions();
        if (options.ignoreDelete()) {
            return;
        }
        Predicate<String> known = field -> isKnown(field, record);
        String reason = missingRequirement(known, table, options);
        if (reason == null) {
            return;
        }
        throw new IllegalStateException(
                String.format(
                        "Cannot write a %s record to table %s: the change event carries only "
                                + "fields %s of the row, but %s.%s",
                        record.kind(),
                        table.name(),
                        new TreeSet<>(knownFields),
                        reason,
                        ignoreDeleteHelps(known, table, options)
                                ? String.format(
                                        " Set '%s' = 'true' to ignore retractions.",
                                        CoreOptions.IGNORE_DELETE.key())
                                : ""));
    }

    /**
     * Retries a rejected retraction against the latest table schema and write policy. The sink
     * chooses its write for the changelog producer when the job is built, so a table whose producer
     * has changed since then keeps the rejection until the job is resubmitted.
     */
    static FileStoreTable refreshTableForPartialRetraction(CdcRecord record, FileStoreTable table) {
        try {
            checkPartialRetraction(record, table);
            return table;
        } catch (IllegalStateException rejected) {
            FileStoreTable latest = table.copyWithLatestSchema(true);
            if (latest.coreOptions().changelogProducer()
                    != table.coreOptions().changelogProducer()) {
                throw new IllegalStateException(
                        String.format(
                                "%s '%s' of table %s changed since the job started. Resubmit "
                                        + "the job to apply the latest table options.",
                                rejected.getMessage(),
                                CoreOptions.CHANGELOG_PRODUCER.key(),
                                table.name()),
                        rejected);
            }
            checkPartialRetraction(record, latest);
            return latest;
        }
    }

    /**
     * Whether a retraction gets the same value of the field as the row it retracts. A field that
     * the record does not carry at all is filled the same way for the row.
     */
    private static boolean isKnown(String field, CdcRecord record) {
        return record.knownFields().contains(field) || !record.data().containsKey(field);
    }

    @Nullable
    private static String missingRequirement(
            Predicate<String> known, FileStoreTable table, CoreOptions options) {
        for (String partitionKey : table.partitionKeys()) {
            if (!known.test(partitionKey)) {
                return String.format(
                        "partition key '%s' is needed to find the row to retract", partitionKey);
            }
        }
        for (String primaryKey : table.primaryKeys()) {
            if (!known.test(primaryKey)) {
                return String.format(
                        "primary key field '%s' is needed to find the row to retract", primaryKey);
            }
        }
        for (String sequenceField : options.sequenceField()) {
            if (!known.test(sequenceField)) {
                return String.format(
                        "sequence field '%s' is needed to order the retraction after the row",
                        sequenceField);
            }
        }
        if (options.mergeEngine() == CoreOptions.MergeEngine.AGGREGATE
                && !options.aggregationRemoveRecordOnDelete()
                && !ignoresRetractions(table, options)) {
            return String.format(
                    "the aggregation merge engine retracts the values of the other fields. A "
                            + "table created with '%s' = 'true' removes the row instead",
                    CoreOptions.AGGREGATION_REMOVE_RECORD_ON_DELETE.key());
        }
        if (options.mergeEngine() == CoreOptions.MergeEngine.FIRST_ROW) {
            return "the first-row merge engine does not accept retractions";
        }
        boolean hasSequenceGroup =
                table.options().keySet().stream()
                        .anyMatch(PartialUpdateMergeFunction::isSequenceGroupOption);
        if (options.mergeEngine() == CoreOptions.MergeEngine.PARTIAL_UPDATE
                && (hasSequenceGroup || !options.partialUpdateRemoveRecordOnDelete())) {
            return hasSequenceGroup
                    ? "the partial-update merge engine retracts each sequence group by the values "
                            + "of its sequence fields"
                    : String.format(
                            "the partial-update merge engine accepts delete records only in "
                                    + "a table created with '%s' = 'true'",
                            CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE.key());
        }
        if (options.changelogProducer() == CoreOptions.ChangelogProducer.INPUT) {
            for (String field : table.rowType().getFieldNames()) {
                if (!known.test(field)) {
                    return String.format(
                            "'%s' = '%s' writes the retraction to the changelog without the value "
                                    + "of field '%s'. Change it to '%s' or '%s' and resubmit "
                                    + "the job to write the stored row instead",
                            CoreOptions.CHANGELOG_PRODUCER.key(),
                            CoreOptions.ChangelogProducer.INPUT,
                            field,
                            CoreOptions.ChangelogProducer.LOOKUP,
                            CoreOptions.ChangelogProducer.FULL_COMPACTION);
                }
            }
        }
        return null;
    }

    /** Whether every field outside the primary key is configured to ignore retractions. */
    private static boolean ignoresRetractions(FileStoreTable table, CoreOptions options) {
        return table.rowType().getFieldNames().stream()
                .filter(field -> !table.primaryKeys().contains(field))
                .allMatch(options::fieldAggIgnoreRetract);
    }

    /**
     * Whether {@code ignore-delete} lets the job continue. The writer checks the NOT NULL fields of
     * a retraction before dropping it: for the deduplicate merge engine without cross-partition
     * update only the primary key and sequence fields, otherwise every field. The aggregation merge
     * engine would add each update to the stored row instead of replacing it. A partial-update
     * table that removes records on delete or on a sequence group cannot set it.
     */
    private static boolean ignoreDeleteHelps(
            Predicate<String> known, FileStoreTable table, CoreOptions options) {
        if (options.mergeEngine() == CoreOptions.MergeEngine.AGGREGATE) {
            return false;
        }
        if (options.mergeEngine() == CoreOptions.MergeEngine.PARTIAL_UPDATE
                && (options.partialUpdateRemoveRecordOnDelete()
                        || table.options()
                                .containsKey(
                                        CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP
                                                .key()))) {
            return false;
        }
        Set<String> checked = null;
        if (options.mergeEngine() == CoreOptions.MergeEngine.DEDUPLICATE
                && !table.schema().crossPartitionUpdate()) {
            checked = new HashSet<>(table.primaryKeys());
            checked.addAll(options.sequenceField());
        }
        for (DataField field : table.rowType().getFields()) {
            boolean isChecked = checked == null || checked.contains(field.name());
            if (isChecked && !field.type().isNullable() && !known.test(field.name())) {
                return false;
            }
        }
        return true;
    }
}
