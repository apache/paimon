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

package org.apache.paimon.rest;

import org.apache.paimon.annotation.Experimental;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.Path;

import java.util.Map;

/**
 * Transforms or enriches the properties of a table data token after it is loaded from the REST
 * catalog server and merged with built-in catalog overrides (such as {@code dlf.oss-endpoint} and
 * {@code io-cache.enabled}).
 *
 * <p>Only the token properties can be changed. The expiration time always comes from the REST
 * catalog server, so a transformer cannot make a token outlive its credentials.
 *
 * <p>Transformations run wherever the token is loaded or refreshed. A token that was already loaded
 * before {@code RESTTokenFileIO} is serialized is reused by workers as long as it is outside the
 * refresh window (one hour before expiration). Otherwise, for example when the engine ships the
 * file IO before any file access, or when the token is close to expiring, each worker loads the
 * token and runs the transformers itself. The implementation must therefore also be on the worker
 * classpath.
 *
 * <p>Implementations must be thread-safe.
 */
@Experimental
@FunctionalInterface
public interface RESTTokenTransformer {

    /**
     * Transforms the data token properties for the target table.
     *
     * @param identifier the resolved table identifier (base table for system tables)
     * @param path the table root path
     * @param token the current token properties, immutable
     * @return the transformed token properties, must not be null and must not contain null keys or
     *     values
     */
    Map<String, String> transform(Identifier identifier, Path path, Map<String, String> token);
}
