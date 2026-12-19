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

import org.apache.paimon.catalog.Identifier;

import javax.annotation.Nullable;

/**
 * Thrown when a conditional schema mutation observes that the persisted base schema version no
 * longer matches the analyzed base schema version at publication time.
 */
public class SchemaEvolutionConflictException extends IllegalStateException {

    private static final long serialVersionUID = 1L;

    @Nullable private final Identifier identifier;
    private final long expectedBaseSchemaId;
    private final long actualSchemaId;

    public SchemaEvolutionConflictException(long expectedBaseSchemaId, long actualSchemaId) {
        super(
                String.format(
                        "Schema changed concurrently (expected base schema id=%d, but current schema id=%d).",
                        expectedBaseSchemaId, actualSchemaId));
        this.identifier = null;
        this.expectedBaseSchemaId = expectedBaseSchemaId;
        this.actualSchemaId = actualSchemaId;
    }

    public SchemaEvolutionConflictException(
            Identifier identifier, long expectedBaseSchemaId, long actualSchemaId) {
        super(
                String.format(
                        "Schema of table '%s' changed concurrently (expected base schema id=%d, but current schema id=%d).",
                        identifier.getFullName(), expectedBaseSchemaId, actualSchemaId));
        this.identifier = identifier;
        this.expectedBaseSchemaId = expectedBaseSchemaId;
        this.actualSchemaId = actualSchemaId;
    }

    public SchemaEvolutionConflictException(
            String message, Throwable cause, long expectedBaseSchemaId, long actualSchemaId) {
        super(message, cause);
        this.identifier = null;
        this.expectedBaseSchemaId = expectedBaseSchemaId;
        this.actualSchemaId = actualSchemaId;
    }

    @Nullable
    public Identifier identifier() {
        return identifier;
    }

    public long expectedBaseSchemaId() {
        return expectedBaseSchemaId;
    }

    public long actualSchemaId() {
        return actualSchemaId;
    }
}
