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

package org.apache.paimon.flink.action.cdc;

import org.apache.paimon.types.DataType;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.nio.charset.Charset;
import java.util.Base64;
import java.util.Collections;
import java.util.Map;
import java.util.Set;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * A Computed column's value is computed from input columns. Only expression with at most two inputs
 * (with referenced field at the first) is supported currently.
 */
public class ComputedColumn implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String columnName;
    @Nullable private final Expression expression;
    @Nullable private final String declaredFieldReference;
    private final boolean caseSensitive;
    private boolean metadataReferencesDisallowed;

    public ComputedColumn(String columnName, Expression expression, boolean caseSensitive) {
        this(columnName, expression, null, caseSensitive);
    }

    private ComputedColumn(
            String columnName,
            @Nullable Expression expression,
            @Nullable String declaredFieldReference,
            boolean caseSensitive) {
        this.columnName = columnName;
        this.expression = expression;
        this.declaredFieldReference = declaredFieldReference;
        this.caseSensitive = caseSensitive;
    }

    /**
     * Creates a column whose expression is built later, when the fields of a source table are
     * known. Database synchronization learns those fields only when a record of the table arrives,
     * so a reference to a source field cannot be checked while the action is built.
     */
    public static ComputedColumn unresolved(
            String columnName, @Nullable String fieldReference, boolean caseSensitive) {
        return new ComputedColumn(columnName, null, fieldReference, caseSensitive);
    }

    /** Whether the expression has been built from the fields of a source table. */
    public boolean isResolved() {
        return expression != null;
    }

    public String columnName() {
        return columnName;
    }

    public DataType columnType() {
        checkArgument(
                expression != null,
                "Computed column '%s' is not resolved. Its expression needs the fields of a source table.",
                columnName);
        return expression.outputType();
    }

    @Nullable
    public String fieldReference() {
        return expression != null ? expression.fieldReference() : declaredFieldReference;
    }

    /** Compute column's value from given argument. Return null if input is null. */
    @Nullable
    public String eval(@Nullable String input) {
        checkArgument(
                expression != null,
                "Computed column '%s' is not resolved. Its expression needs the fields of a source table.",
                columnName);
        if (fieldReference() != null && input == null) {
            return null;
        }
        return expression.eval(input);
    }

    /**
     * Evaluates this column against a source record. The referenced field is matched by exact name,
     * or ignoring case when the catalog is case-insensitive (record keys keep the case of the
     * source system).
     */
    @Nullable
    public String evalFromRecord(Map<String, String> rowData) {
        return evalFromRecord(rowData, Collections.emptySet());
    }

    /** Evaluate binary source fields as text, preserving the existing expression semantics. */
    @Nullable
    public String evalFromRecord(Map<String, String> rowData, Set<String> base64EncodedFields) {
        return evalFromRecord(rowData, base64EncodedFields, Collections.emptyMap());
    }

    /** Source and previously computed fields take precedence over metadata, including nulls. */
    @Nullable
    public String evalFromRecord(
            Map<String, String> rowData,
            Set<String> base64EncodedFields,
            Map<String, String> metadataValues) {
        String field = referencedField(rowData);
        if (field != null) {
            return eval(
                    decodeBase64IfNeeded(rowData.get(field), base64EncodedFields.contains(field)));
        }

        field = referencedField(metadataValues);
        if (field != null) {
            checkMetadataReferenceAllowed();
            return eval(metadataValues.get(field));
        }
        return eval(null);
    }

    void disallowMetadataReferences() {
        metadataReferencesDisallowed = true;
    }

    void checkMetadataReferenceAllowed() {
        checkArgument(
                !metadataReferencesDisallowed,
                "Computed column '%s' references metadata column '%s'. "
                        + "Metadata references in computed columns are only supported for append-only tables without primary keys.",
                columnName,
                fieldReference());
    }

    @Nullable
    private String referencedField(Map<String, String> values) {
        String reference = fieldReference();
        if (reference == null) {
            return null;
        }
        if (values.containsKey(reference)) {
            return reference;
        }
        if (!caseSensitive) {
            for (String field : values.keySet()) {
                if (reference.equalsIgnoreCase(field)) {
                    return field;
                }
            }
        }
        return null;
    }

    /**
     * Decodes a marked Base64 binary value to text for expression evaluation.
     *
     * <p>Null and unmarked values are returned unchanged. Marked non-null values must contain valid
     * Base64. The default charset preserves the previous {@code new String(bytes)} interpretation
     * for computed columns; the record retains its Base64 value so the sink can recover the
     * original bytes.
     */
    @Nullable
    private String decodeBase64IfNeeded(@Nullable String value, boolean base64Encoded) {
        return value != null && base64Encoded
                ? new String(Base64.getDecoder().decode(value), Charset.defaultCharset())
                : value;
    }
}
