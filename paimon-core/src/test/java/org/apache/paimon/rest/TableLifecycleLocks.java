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

import org.apache.paimon.catalog.Identifier;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Stable, deadlock-ordered locks for table-name lifecycle operations in the test server. */
final class TableLifecycleLocks {

    private final Map<Identifier, Object> locks = new ConcurrentHashMap<>();

    Object lock(Identifier tableName) {
        return locks.computeIfAbsent(tableName, ignored -> new Object());
    }

    Object[] ordered(Identifier left, Identifier right) {
        int cmp = left.getDatabaseName().compareTo(right.getDatabaseName());
        if (cmp == 0) {
            cmp = left.getObjectName().compareTo(right.getObjectName());
        }
        return cmp <= 0
                ? new Object[] {lock(left), lock(right)}
                : new Object[] {lock(right), lock(left)};
    }
}
