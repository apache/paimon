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

package org.apache.paimon.resource;

import org.apache.paimon.annotation.Public;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * Enumeration of resource types supported by Paimon.
 *
 * @since 2.2.0
 */
@Public
public enum ResourceType {

    /** A general file resource. */
    FILE("file"),

    /** An archive resource (e.g., zip, tar). */
    ARCHIVE("archive"),

    /** A JAR resource. */
    JAR("jar"),

    /** A Python resource. */
    PY("py");

    private final String value;

    ResourceType(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    /** Validates the name suffix required by this resource type. */
    public void validateName(String name) {
        checkArgument(name != null, "Resource name must not be null.");
        if (this == JAR && !name.endsWith(".jar")) {
            throw new IllegalArgumentException(
                    "JAR resource name must end with '.jar', but got: " + name);
        }
        if (this == PY && !name.endsWith(".py")) {
            throw new IllegalArgumentException(
                    "PY resource name must end with '.py', but got: " + name);
        }
    }

    /** Parse a string value to {@link ResourceType}, case-insensitive. */
    public static ResourceType fromValue(String value) {
        for (ResourceType type : values()) {
            if (type.value.equalsIgnoreCase(value)) {
                return type;
            }
        }
        throw new IllegalArgumentException("Unknown resource type: " + value);
    }

    @Override
    public String toString() {
        return value;
    }
}
