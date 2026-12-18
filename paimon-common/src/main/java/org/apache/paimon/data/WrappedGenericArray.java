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

import javax.annotation.Nullable;

import java.util.function.UnaryOperator;

/**
 * An internal {@link InternalArray} wrapper backed by a nullable {@link GenericArray} of live
 * elements that preserves transient wrapper metadata across in-memory copies while delegating
 * logical nullability, {@link Object#equals(Object)}, and {@link Object#hashCode()} to {@link
 * #wrappedArray()}.
 */
public interface WrappedGenericArray extends InternalArray {

    /**
     * Returns the underlying {@link GenericArray} of live elements, or {@code null} when the
     * logical SQL value is {@code NULL} and this wrapper carries only transient metadata.
     */
    @Nullable
    GenericArray wrappedArray();

    /** Returns whether the logical SQL value of this wrapper is {@code NULL}. */
    default boolean isNull() {
        return wrappedArray() == null;
    }

    /** Returns an independent copy of this wrapper using {@code arrayCopier} for backing arrays. */
    InternalArray copy(UnaryOperator<GenericArray> arrayCopier);
}
