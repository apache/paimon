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
import org.apache.paimon.options.ConfigOption;
import org.apache.paimon.options.FallbackKey;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.BlobType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.VectorType;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.StringUtils;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/** Column comment directives for CREATE TABLE and ADD COLUMN. */
public final class ColumnDirectiveUtils {

    public static final String BLOB_FIELD_DIRECTIVE = "__BLOB_FIELD";
    public static final String BLOB_DESCRIPTOR_FIELD_DIRECTIVE = "__BLOB_DESCRIPTOR_FIELD";
    public static final String BLOB_VIEW_FIELD_DIRECTIVE = "__BLOB_VIEW_FIELD";
    public static final String VIDEO_FRAME_FIELD_DIRECTIVE = "__VIDEO_FRAME_FIELD";
    public static final String VECTOR_FIELD_DIRECTIVE = "__VECTOR_FIELD";
    public static final String DECIMAL_FIELD_DIRECTIVE = "__DECIMAL_FIELD";

    private ColumnDirectiveUtils() {}

    /** Restore the decimal type in SQL catalogs that expose wide decimals as STRING. */
    @Nullable
    public static String columnCommentForSql(DataField field) {
        if (!DataTypeChecks.isDecimal256(field.type())) {
            return field.description();
        }
        DecimalType type = (DecimalType) field.type();
        String directive =
                DECIMAL_FIELD_DIRECTIVE + ";" + type.getPrecision() + "," + type.getScale();
        return field.description() == null ? directive : directive + "; " + field.description();
    }

    /**
     * Parses the comment of an {@code ALTER TABLE ADD COLUMN} statement. Returns {@code null} when
     * the comment is a regular user comment; returns a {@link ParsedDirective} when the comment
     * begins with a supported directive. Throws {@link IllegalArgumentException} when the comment
     * begins with {@code __BLOB}, {@code __VIDEO}, {@code __VECTOR} or {@code __DECIMAL} but is not
     * one of the supported directives.
     */
    @Nullable
    public static ParsedDirective parseAddColumnComment(@Nullable String comment) {
        if (comment == null) {
            return null;
        }
        comment = StringUtils.trim(comment);
        if (comment.startsWith("__DECIMAL")) {
            return parseDecimalDirective(comment);
        }
        if (comment.startsWith("__VECTOR")) {
            return parseVectorDirective(comment);
        }
        if (!comment.startsWith("__BLOB") && !comment.startsWith("__VIDEO")) {
            return null;
        }
        String optionKey = matchDirective(comment, VIDEO_FRAME_FIELD_DIRECTIVE);
        String marker = VIDEO_FRAME_FIELD_DIRECTIVE;
        if (optionKey == null) {
            optionKey = matchDirective(comment, BLOB_VIEW_FIELD_DIRECTIVE);
            marker = BLOB_VIEW_FIELD_DIRECTIVE;
        }
        if (optionKey == null) {
            optionKey = matchDirective(comment, BLOB_DESCRIPTOR_FIELD_DIRECTIVE);
            marker = BLOB_DESCRIPTOR_FIELD_DIRECTIVE;
        }
        if (optionKey == null) {
            optionKey = matchDirective(comment, BLOB_FIELD_DIRECTIVE);
            marker = BLOB_FIELD_DIRECTIVE;
        }
        Preconditions.checkArgument(
                optionKey != null,
                "Unsupported %s directive in column comment: '%s'. Supported directives are "
                        + "'%s', '%s', '%s' and '%s'.",
                comment.startsWith("__VIDEO") ? "VIDEO" : "BLOB",
                comment,
                BLOB_FIELD_DIRECTIVE,
                BLOB_DESCRIPTOR_FIELD_DIRECTIVE,
                BLOB_VIEW_FIELD_DIRECTIVE,
                VIDEO_FRAME_FIELD_DIRECTIVE);
        String realComment =
                comment.length() == marker.length()
                        ? null
                        : comment.substring(marker.length() + 1).trim();
        if (realComment != null && realComment.isEmpty()) {
            realComment = null;
        }
        return new ParsedDirective(optionKey, realComment, 0, null);
    }

    private static ParsedDirective parseDecimalDirective(String comment) {
        String[] parts = comment.split(";", 3);
        String[] params = parts.length > 1 ? parts[1].split(",", -1) : new String[0];
        Preconditions.checkArgument(
                DECIMAL_FIELD_DIRECTIVE.equals(parts[0]) && params.length == 2,
                "Invalid DECIMAL directive '%s'. Expected '%s;precision,scale[; comment]'.",
                comment,
                DECIMAL_FIELD_DIRECTIVE);
        int precision;
        int scale;
        try {
            precision = Integer.parseInt(params[0].trim());
            scale = Integer.parseInt(params[1].trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "Expected integer precision and scale in DECIMAL directive: " + comment, e);
        }
        Preconditions.checkArgument(
                precision > DecimalType.MAX_DECIMAL128_PRECISION
                        && precision <= DecimalType.MAX_PRECISION,
                "DECIMAL directive precision must be between %s and %s, but was %s.",
                DecimalType.MAX_DECIMAL128_PRECISION + 1,
                DecimalType.MAX_PRECISION,
                precision);
        DecimalType decimalType = new DecimalType(precision, scale);
        String realComment = parts.length == 3 ? parts[2].trim() : "";
        return new ParsedDirective(
                null, realComment.isEmpty() ? null : realComment, 0, decimalType);
    }

    private static ParsedDirective parseVectorDirective(String comment) {
        String optionKey = matchDirective(comment, VECTOR_FIELD_DIRECTIVE);
        Preconditions.checkArgument(
                optionKey != null,
                "Unsupported VECTOR directive in column comment: '%s'. Supported directive is '%s'.",
                comment,
                VECTOR_FIELD_DIRECTIVE);
        if (comment.length() == VECTOR_FIELD_DIRECTIVE.length()) {
            throw new IllegalArgumentException(
                    String.format(
                            "VECTOR directive '%s' requires a dimension, e.g. '%s;128' or '%s;128; my comment'.",
                            comment, VECTOR_FIELD_DIRECTIVE, VECTOR_FIELD_DIRECTIVE));
        }
        String rest = comment.substring(VECTOR_FIELD_DIRECTIVE.length() + 1);
        int dimEnd = rest.indexOf(';');
        String dimStr;
        String realComment;
        if (dimEnd < 0) {
            dimStr = rest.trim();
            realComment = null;
        } else {
            dimStr = rest.substring(0, dimEnd).trim();
            realComment = rest.substring(dimEnd + 1).trim();
            if (realComment.isEmpty()) {
                realComment = null;
            }
        }
        int dim;
        try {
            dim = Integer.parseInt(dimStr);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    String.format(
                            "Expected an integer dimension after '%s;', but got: '%s'.",
                            VECTOR_FIELD_DIRECTIVE, dimStr));
        }
        Preconditions.checkArgument(dim >= 1, "Vector dimension must be >= 1, but got: %s.", dim);
        return new ParsedDirective(optionKey, realComment, dim, null);
    }

    @Nullable
    private static String matchDirective(String comment, String marker) {
        if (!comment.startsWith(marker)) {
            return null;
        }
        if (comment.length() == marker.length()) {
            return optionKeyFor(marker);
        }
        return comment.charAt(marker.length()) == ';' ? optionKeyFor(marker) : null;
    }

    private static String optionKeyFor(String marker) {
        if (BLOB_FIELD_DIRECTIVE.equals(marker)) {
            return CoreOptions.BLOB_FIELD.key();
        } else if (BLOB_DESCRIPTOR_FIELD_DIRECTIVE.equals(marker)) {
            return CoreOptions.BLOB_DESCRIPTOR_FIELD.key();
        } else if (BLOB_VIEW_FIELD_DIRECTIVE.equals(marker)) {
            return CoreOptions.BLOB_VIEW_FIELD.key();
        } else if (VIDEO_FRAME_FIELD_DIRECTIVE.equals(marker)) {
            return CoreOptions.VIDEO_FRAME_FIELD.key();
        } else if (VECTOR_FIELD_DIRECTIVE.equals(marker)) {
            return CoreOptions.VECTOR_FIELD.key();
        } else {
            throw new IllegalArgumentException("Unsupported directive: " + marker);
        }
    }

    /**
     * Parses the comment, converts the type, and updates the corresponding option if needed.
     * Returns {@code null} when the comment is not a directive.
     */
    @Nullable
    public static ConvertedColumn applyAddColumnDirective(
            @Nullable String comment,
            String fieldName,
            DataType sourceType,
            Map<String, String> options) {
        ParsedDirective directive = parseAddColumnComment(comment);
        if (directive == null) {
            return null;
        }
        DataType newType = convertType(directive, fieldName, sourceType);
        if (directive.optionKey() != null) {
            modifyFieldOptions(directive.optionKey(), fieldName, options);
        }
        return new ConvertedColumn(newType, directive.realComment());
    }

    /**
     * Process comment directives on every field of a {@link Schema} used for CREATE TABLE. Fields
     * whose comment matches a directive get their type converted and the directive prefix stripped
     * from the stored comment.
     */
    public static Schema applyDirectives(Schema schema) {
        List<DataField> fields = schema.fields();
        Map<String, String> options = new HashMap<>(schema.options());
        List<DataField> newFields = new ArrayList<>(fields.size());
        boolean changed = false;

        for (DataField field : fields) {
            ConvertedColumn converted =
                    applyAddColumnDirective(
                            field.description(), field.name(), field.type(), options);
            if (converted == null) {
                newFields.add(field);
            } else {
                changed = true;
                newFields.add(field.newType(converted.type()).newDescription(converted.comment()));
            }
        }

        if (!changed) {
            return schema;
        }
        return new Schema(
                newFields, schema.partitionKeys(), schema.primaryKeys(), options, schema.comment());
    }

    private static DataType convertType(
            ParsedDirective directive, String fieldName, DataType sourceType) {
        if (directive.decimalType != null) {
            Preconditions.checkArgument(
                    sourceType.equalsIgnoreNullable(DataTypes.STRING()),
                    "Column %s declared with a DECIMAL directive must be of STRING type, but was %s.",
                    fieldName,
                    sourceType);
            return directive.decimalType.copy(sourceType.isNullable());
        } else if (directive.isVector()) {
            Preconditions.checkArgument(
                    sourceType.getTypeRoot() == DataTypeRoot.ARRAY,
                    "Column %s declared with a VECTOR directive must be of ARRAY type, but was %s.",
                    fieldName,
                    sourceType);
            DataType elementType = ((ArrayType) sourceType).getElementType();
            return new VectorType(sourceType.isNullable(), directive.vectorDim(), elementType);
        } else {
            DataTypeRoot root = sourceType.getTypeRoot();
            if (root == DataTypeRoot.ARRAY) {
                Preconditions.checkArgument(
                        CoreOptions.BLOB_FIELD.key().equals(directive.optionKey()),
                        "Column %s declared with '%s' must be of BYTES, BINARY or BLOB type, but was %s. "
                                + "ARRAY<BLOB> is only supported by '%s'.",
                        fieldName,
                        directive.optionKey(),
                        sourceType,
                        CoreOptions.BLOB_FIELD.key());
                DataType elementType = ((ArrayType) sourceType).getElementType();
                Preconditions.checkArgument(
                        isBlobSourceRoot(elementType.getTypeRoot()),
                        "Column %s declared with a BLOB directive must be of BYTES, BINARY, "
                                + "BLOB, ARRAY<BYTES>, ARRAY<BINARY> or ARRAY<BLOB> type, but was %s.",
                        fieldName,
                        sourceType);
                return new ArrayType(
                        sourceType.isNullable(), new BlobType(elementType.isNullable()));
            }
            if (root == DataTypeRoot.MAP) {
                Preconditions.checkArgument(
                        CoreOptions.BLOB_FIELD.key().equals(directive.optionKey()),
                        "Column %s declared with '%s' must be of BYTES, BINARY or BLOB type, but was %s. "
                                + "MAP<X, BLOB> is only supported by '%s'.",
                        fieldName,
                        directive.optionKey(),
                        sourceType,
                        CoreOptions.BLOB_FIELD.key());
                MapType mapType = (MapType) sourceType;
                Preconditions.checkArgument(
                        isBlobSourceRoot(mapType.getValueType().getTypeRoot()),
                        "Column %s declared with a BLOB directive must have a BINARY, "
                                + "VARBINARY or BLOB map value type, but was %s.",
                        fieldName,
                        sourceType);
                return new MapType(
                        sourceType.isNullable(),
                        mapType.getKeyType(),
                        new BlobType(mapType.getValueType().isNullable()));
            }
            Preconditions.checkArgument(
                    isBlobSourceRoot(root),
                    "Column %s declared with a BLOB directive must be of BYTES, BINARY, "
                            + "BLOB, ARRAY<BYTES>, ARRAY<BINARY> or ARRAY<BLOB> type, or a "
                            + "supported MAP<X, BYTES/BINARY/BLOB> type, but was %s.",
                    fieldName,
                    sourceType);
            return new BlobType(sourceType.isNullable());
        }
    }

    private static boolean isBlobSourceRoot(DataTypeRoot root) {
        return root == DataTypeRoot.VARBINARY
                || root == DataTypeRoot.BINARY
                || root == DataTypeRoot.BLOB;
    }

    /**
     * Append {@code fieldName} to the comma-separated option identified by {@code optionKey}. If
     * the canonical key is empty but a fallback key holds the value (e.g. legacy {@code
     * blob.stored-descriptor-fields}), the fallback value is migrated to the canonical key before
     * appending so old entries are not shadowed.
     */
    public static void modifyFieldOptions(
            String optionKey, String fieldName, Map<String, String> options) {
        ConfigOption<String> option;
        if (CoreOptions.BLOB_FIELD.key().equals(optionKey)) {
            option = CoreOptions.BLOB_FIELD;
        } else if (CoreOptions.BLOB_DESCRIPTOR_FIELD.key().equals(optionKey)) {
            option = CoreOptions.BLOB_DESCRIPTOR_FIELD;
        } else if (CoreOptions.BLOB_VIEW_FIELD.key().equals(optionKey)) {
            option = CoreOptions.BLOB_VIEW_FIELD;
        } else if (CoreOptions.VIDEO_FRAME_FIELD.key().equals(optionKey)) {
            option = CoreOptions.VIDEO_FRAME_FIELD;
        } else if (CoreOptions.VECTOR_FIELD.key().equals(optionKey)) {
            option = CoreOptions.VECTOR_FIELD;
        } else {
            throw new IllegalArgumentException("Unsupported directive: " + optionKey);
        }

        String existing = options.get(optionKey);
        if (existing == null || existing.isEmpty()) {
            for (FallbackKey fk : option.fallbackKeys()) {
                String fallbackValue = options.remove(fk.getKey());
                if (fallbackValue != null && !fallbackValue.isEmpty()) {
                    existing = fallbackValue;
                    break;
                }
            }
        }

        Set<String> values = new LinkedHashSet<>();
        if (existing != null) {
            values.addAll(
                    Arrays.stream(existing.split(","))
                            .map(String::trim)
                            .filter(str -> !str.isEmpty())
                            .collect(Collectors.toList()));
        }
        values.add(fieldName);

        String newValue = StringUtils.join(values.iterator(), ",");
        options.put(optionKey, newValue);
    }

    private static final ConfigOption<String>[] BLOB_OPTIONS =
            new ConfigOption[] {
                CoreOptions.BLOB_FIELD,
                CoreOptions.BLOB_DESCRIPTOR_FIELD,
                CoreOptions.BLOB_VIEW_FIELD,
                CoreOptions.VIDEO_FRAME_FIELD
            };

    private static final ConfigOption<String>[] VECTOR_OPTIONS =
            new ConfigOption[] {CoreOptions.VECTOR_FIELD};

    /**
     * Remove directive-managed options when a BLOB or VECTOR column is dropped. Only acts on BLOB,
     * {@code ARRAY<BLOB>}, {@code MAP<X, BLOB>} or VECTOR type columns; other types are ignored.
     */
    public static void removeDroppedDirectiveOptions(
            String fieldName, DataType type, Map<String, String> options) {
        if (BlobType.isBlobFileField(type)) {
            for (ConfigOption<String> option : BLOB_OPTIONS) {
                removeFromCsvOption(option.key(), fieldName, options);
                for (FallbackKey fk : option.fallbackKeys()) {
                    removeFromCsvOption(fk.getKey(), fieldName, options);
                }
            }
        } else if (type.getTypeRoot() == DataTypeRoot.VECTOR) {
            for (ConfigOption<String> option : VECTOR_OPTIONS) {
                removeFromCsvOption(option.key(), fieldName, options);
                for (FallbackKey fk : option.fallbackKeys()) {
                    removeFromCsvOption(fk.getKey(), fieldName, options);
                }
            }
            options.remove(String.format("field.%s.vector-dim", fieldName));
        } else if (type.getTypeRoot() == DataTypeRoot.MAP) {
            options.remove(
                    CoreOptions.FIELDS_PREFIX
                            + "."
                            + fieldName
                            + "."
                            + CoreOptions.MAP_STORAGE_LAYOUT);
            options.remove(
                    CoreOptions.FIELDS_PREFIX
                            + "."
                            + fieldName
                            + "."
                            + CoreOptions.MAP_SHARED_SHREDDING_MAX_COLUMNS);
            options.remove(
                    CoreOptions.FIELDS_PREFIX
                            + "."
                            + fieldName
                            + "."
                            + CoreOptions.MAP_SHARED_SHREDDING_COLUMN_PLACEMENT_POLICY);
            options.remove(
                    CoreOptions.FIELDS_PREFIX
                            + "."
                            + fieldName
                            + "."
                            + CoreOptions.MAP_SHARED_SHREDDING_REQUIRED_KEYS);
        }
    }

    private static void removeFromCsvOption(
            String key, String fieldName, Map<String, String> options) {
        String existing = options.get(key);
        if (existing == null || existing.isEmpty()) {
            return;
        }
        StringBuilder sb = new StringBuilder();
        for (String v : existing.split(",")) {
            String trimmed = v.trim();
            if (trimmed.isEmpty() || trimmed.equals(fieldName)) {
                continue;
            }
            if (sb.length() > 0) {
                sb.append(',');
            }
            sb.append(trimmed);
        }
        if (sb.length() == 0) {
            options.remove(key);
        } else {
            options.put(key, sb.toString());
        }
    }

    /** Result of {@link #applyAddColumnDirective}: the converted type and effective comment. */
    public static final class ConvertedColumn {
        private final DataType type;
        @Nullable private final String comment;

        private ConvertedColumn(DataType type, @Nullable String comment) {
            this.type = type;
            this.comment = comment;
        }

        public DataType type() {
            return type;
        }

        @Nullable
        public String comment() {
            return comment;
        }
    }

    /** Parsed column directive with its optional table option and type parameters. */
    public static final class ParsedDirective {
        @Nullable private final String optionKey;
        @Nullable private final String realComment;
        private final int vectorDim;
        @Nullable private final DecimalType decimalType;

        private ParsedDirective(
                @Nullable String optionKey,
                @Nullable String realComment,
                int vectorDim,
                @Nullable DecimalType decimalType) {
            this.optionKey = optionKey;
            this.realComment = realComment;
            this.vectorDim = vectorDim;
            this.decimalType = decimalType;
        }

        @Nullable
        public String optionKey() {
            return optionKey;
        }

        @Nullable
        public String realComment() {
            return realComment;
        }

        public boolean isVector() {
            return vectorDim > 0;
        }

        public int vectorDim() {
            return vectorDim;
        }
    }
}
