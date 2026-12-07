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

package org.apache.paimon.casting;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.VarCharType;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** {@link DataTypeFamily#CHARACTER_STRING} to {@link DataTypeRoot#ARRAY} cast rule. */
class StringToArrayCastRule extends AbstractCastRule<BinaryString, InternalArray> {

    static final StringToArrayCastRule INSTANCE = new StringToArrayCastRule();

    // Pattern for bracket format: [element1, element2, element3]
    private static final Pattern BRACKET_ARRAY_PATTERN =
            Pattern.compile("^\\s*\\[(.*)\\]\\s*$", Pattern.DOTALL);

    // Pattern for SQL function format: ARRAY(element1, element2, element3)
    private static final Pattern FUNCTION_ARRAY_PATTERN =
            Pattern.compile(
                    "^\\s*ARRAY\\s*\\((.*)\\)\\s*$", Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

    private StringToArrayCastRule() {
        super(
                CastRulePredicate.builder()
                        .input(DataTypeFamily.CHARACTER_STRING)
                        .target(DataTypeRoot.ARRAY)
                        .build());
    }

    @Override
    public CastExecutor<BinaryString, InternalArray> create(
            DataType inputType, DataType targetType) {
        ArrayType arrayType = (ArrayType) targetType;
        @SuppressWarnings("unchecked")
        CastExecutor<BinaryString, Object> elementCastExecutor =
                (CastExecutor<BinaryString, Object>)
                        CastExecutors.resolve(VarCharType.STRING_TYPE, arrayType.getElementType());
        if (elementCastExecutor == null) {
            throw new RuntimeException(
                    "Cannot cast string to array element type: " + arrayType.getElementType());
        }
        return value -> parseArray(value, elementCastExecutor);
    }

    private InternalArray parseArray(
            BinaryString value, CastExecutor<BinaryString, Object> elementCastExecutor) {
        try {
            String str = value.toString().trim();
            if ("NULL".equalsIgnoreCase(str)) {
                return null;
            }
            if ("[]".equals(str) || "ARRAY()".equalsIgnoreCase(str)) {
                return new GenericArray(new Object[0]);
            }

            String content = extractArrayContent(str);
            if (content.isEmpty()) {
                return new GenericArray(new Object[0]);
            }

            List<Object> elements = parseArrayElements(content, elementCastExecutor);
            return new GenericArray(elements.toArray());
        } catch (Exception e) {
            throw new RuntimeException(
                    "Cannot parse '" + value + "' as ARRAY: " + e.getMessage(), e);
        }
    }

    /**
     * Extract content from array string, supporting both bracket format [a, b, c] and SQL function
     * format ARRAY(a, b, c).
     */
    private String extractArrayContent(String str) {
        // Try bracket format first: [element1, element2, element3]
        Matcher bracketMatcher = BRACKET_ARRAY_PATTERN.matcher(str);
        if (bracketMatcher.matches()) {
            return bracketMatcher.group(1).trim();
        }

        // Try SQL function format: ARRAY(element1, element2, element3)
        Matcher functionMatcher = FUNCTION_ARRAY_PATTERN.matcher(str);
        if (functionMatcher.matches()) {
            return functionMatcher.group(1).trim();
        }

        throw new RuntimeException(
                "Invalid array format: " + str + ". Expected format: [a, b, c] or ARRAY(a, b, c)");
    }

    private List<Object> parseArrayElements(
            String content, CastExecutor<BinaryString, Object> elementCastExecutor) {
        List<Object> elements = new ArrayList<>();
        for (TokenSplitter.Token token : TokenSplitter.split(content)) {
            String value = token.value();
            // only an unquoted null is the null element; "null" is the four-character string
            Object element =
                    !token.literal() && "null".equals(value)
                            ? null
                            : elementCastExecutor.cast(BinaryString.fromString(value));
            elements.add(element);
        }
        return elements;
    }
}
