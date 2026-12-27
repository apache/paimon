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

package org.apache.paimon.mergetree.compact.aggregate;

import org.apache.paimon.data.GenericMap;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.utils.InternalRowUtils;

import java.util.HashMap;
import java.util.Map;

/** Compares composite map keys by their logical values across row representations. */
final class CompositeMapKey {

    private final DataType type;
    private final Object value;

    private CompositeMapKey(DataType type, Object value) {
        this.type = type;
        this.value = value;
    }

    static Object wrap(DataType type, Object key) {
        return key == null || !type.is(DataTypeFamily.CONSTRUCTED)
                ? key
                : new CompositeMapKey(type, key);
    }

    static GenericMap toGenericMap(DataType type, Map<Object, Object> map) {
        if (!type.is(DataTypeFamily.CONSTRUCTED)) {
            return new GenericMap(map);
        }

        // The result map also hashes its keys. Columnar views cannot be used directly.
        Map<Object, Object> result = new HashMap<>(map.size());
        map.forEach(
                (key, value) ->
                        result.put(
                                key == null
                                        ? null
                                        : InternalRowUtils.copy(
                                                ((CompositeMapKey) key).value, type),
                                value));
        return new GenericMap(result);
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof CompositeMapKey)) {
            return false;
        }
        CompositeMapKey that = (CompositeMapKey) other;
        return type.equals(that.type) && InternalRowUtils.equals(value, that.value, type);
    }

    @Override
    public int hashCode() {
        return InternalRowUtils.hash(value, type);
    }
}
