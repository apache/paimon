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

package org.apache.paimon.data;

import org.apache.paimon.types.DecimalType;
import org.apache.paimon.utils.DecimalUtils;

import java.util.HashSet;
import java.util.Set;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Base for engine array adapters that expose high-precision decimals as strings. */
public abstract class StringDecimalArray implements InternalArray {

    private boolean mapKeys;
    private Decimal[] convertedKeys;

    /** Mark the key array before the writer supplies the target decimal precision and scale. */
    public final InternalArray asMapKeys() {
        mapKeys = true;
        return this;
    }

    @Override
    public final Decimal getDecimal(int pos, int precision, int scale) {
        if (precision <= DecimalType.MAX_DECIMAL128_PRECISION) {
            return getNativeDecimal(pos, precision, scale);
        }
        if (!mapKeys) {
            return parse(pos, precision, scale);
        }
        if (convertedKeys == null) {
            // Different strings can become equal after conversion or rounding. Validate once,
            // independent of the order in which a writer requests the keys.
            Decimal[] keys = new Decimal[size()];
            Set<Decimal> seen = new HashSet<>();
            for (int i = 0; i < keys.length; i++) {
                Decimal key = isNullAt(i) ? null : parse(i, precision, scale);
                checkArgument(
                        seen.add(key),
                        "Duplicate map key after conversion to DECIMAL(%s, %s): %s",
                        precision,
                        scale,
                        key);
                keys[i] = key;
            }
            convertedKeys = keys;
        }
        return convertedKeys[pos];
    }

    private Decimal parse(int pos, int precision, int scale) {
        return DecimalUtils.parseDecimal(getString(pos).toString(), precision, scale);
    }

    protected abstract Decimal getNativeDecimal(int pos, int precision, int scale);
}
