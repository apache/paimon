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

package org.apache.paimon.globalindex.bitmap;

import org.apache.paimon.data.Decimal;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.KeySerializer;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.memory.MemorySlice;
import org.apache.paimon.predicate.ArrayContains;
import org.apache.paimon.predicate.ArrayContainsAll;
import org.apache.paimon.predicate.ArraysOverlap;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.LeafFunction;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.RowType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;

import static org.apache.paimon.predicate.CompareUtils.compareLiteral;

/** Exposes array-element membership over the bitmap global index format. */
public class MultiValueBitmapIndexReader implements GlobalIndexReader {

    private final KeySerializer keySerializer;
    private final DataType elementType;
    private final Set<Integer> indexedChildren;
    private final LazyFilteredBitmapReader bitmapReader;

    MultiValueBitmapIndexReader(
            GlobalIndexFileReader fileReader,
            List<GlobalIndexIOMeta> files,
            KeySerializer keySerializer,
            long totalRowCount,
            ExecutorService executor,
            DataType elementType) {
        this.elementType = elementType;
        Set<Integer> children = null;
        if (elementType instanceof RowType) {
            List<GlobalIndexIOMeta> unwrapped = new ArrayList<>(files.size());
            for (GlobalIndexIOMeta file : files) {
                MultiValueIndexFileMeta meta = MultiValueIndexFileMeta.deserialize(file.metadata());
                Set<Integer> current = new HashSet<>();
                for (int id : meta.indexedChildFieldIds()) {
                    current.add(id);
                }
                if (children == null) {
                    children = current;
                } else {
                    children.retainAll(current);
                }
                unwrapped.add(
                        new GlobalIndexIOMeta(
                                file.filePath(), file.fileSize(), file.rowCount(), meta.bounds()));
            }
            files = unwrapped;
        }
        this.indexedChildren = children == null ? Collections.emptySet() : children;
        this.keySerializer = keySerializer;
        this.bitmapReader =
                new LazyFilteredBitmapReader(
                        fileReader, files, keySerializer, 0, totalRowCount, executor);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitArrayField(
            FieldRef fieldRef, int fieldId, LeafFunction function, List<Object> literals) {
        if (!(elementType instanceof RowType)
                || !((RowType) elementType).containsField(fieldId)
                || !indexedChildren.contains(fieldId)) {
            return unsupported();
        }
        boolean all = function instanceof ArrayContainsAll;
        if (!(function instanceof ArrayContains) && !(function instanceof ArraysOverlap) && !all) {
            return unsupported();
        }
        if (literals.isEmpty()) {
            return all
                    ? unsupported()
                    : CompletableFuture.completedFuture(
                            Optional.of(GlobalIndexResult.createEmpty()));
        }
        DataField child = ((RowType) elementType).getField(fieldId);
        KeySerializer serializer = MultiValueGlobalIndexer.childSerializer(child.type());
        Map<BitmapGlobalIndexFormat.SerializedKey, Object> keys = new LinkedHashMap<>();
        for (Object literal : literals) {
            if (literal == null) {
                if (all) {
                    return CompletableFuture.completedFuture(
                            Optional.of(GlobalIndexResult.createEmpty()));
                }
                continue;
            }
            Optional<byte[]> key = childKey(child, serializer, literal);
            if (!key.isPresent()) {
                return unsupported();
            }
            keys.put(new BitmapGlobalIndexFormat.SerializedKey(key.get()), key.get());
        }
        if (keys.isEmpty()) {
            return CompletableFuture.completedFuture(Optional.of(GlobalIndexResult.createEmpty()));
        }
        if (function instanceof ArraysOverlap) {
            return bitmapReader.visitIn(fieldRef, new ArrayList<>(keys.values()));
        }
        List<CompletableFuture<Optional<GlobalIndexResult>>> futures = new ArrayList<>(keys.size());
        for (Object key : keys.values()) {
            futures.add(bitmapReader.visitEqual(fieldRef, key));
        }
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .thenApply(
                        ignored -> {
                            GlobalIndexResult result = null;
                            for (CompletableFuture<Optional<GlobalIndexResult>> future : futures) {
                                Optional<GlobalIndexResult> current = future.join();
                                if (!current.isPresent()) {
                                    return Optional.empty();
                                }
                                result =
                                        result == null
                                                ? current.get()
                                                : all
                                                        ? result.and(current.get())
                                                        : result.or(current.get());
                            }
                            return Optional.of(result);
                        });
    }

    private Optional<byte[]> childKey(DataField child, KeySerializer serializer, Object literal) {
        Object key = literal;
        if (child.type() instanceof DecimalType) {
            DecimalType type = (DecimalType) child.type();
            key =
                    Decimal.fromBigDecimal(
                            ((Decimal) literal).toBigDecimal(),
                            type.getPrecision(),
                            type.getScale());
            if (key == null || compareLiteral(child.type(), literal, key) != 0) {
                return Optional.empty();
            }
        }
        // Only return exact matches: encoding must not truncate the query's precision.
        Object decoded = serializer.deserialize(MemorySlice.wrap(serializer.serialize(key)));
        if (compareLiteral(child.type(), literal, decoded) != 0) {
            return Optional.empty();
        }
        return Optional.of(MultiValueGlobalIndexer.fieldKey(child.id(), serializer, key));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitIsNotNull(FieldRef fieldRef) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitIsNull(FieldRef fieldRef) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitArrayContains(
            FieldRef fieldRef, Object literal) {
        if (elementType instanceof RowType) {
            return unsupported();
        }
        return bitmapReader.visitEqual(fieldRef, literal);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitArraysOverlap(
            FieldRef fieldRef, List<Object> literals) {
        if (elementType instanceof RowType) {
            return unsupported();
        }
        return bitmapReader.visitIn(fieldRef, literals);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitArrayContainsAll(
            FieldRef fieldRef, List<Object> literals) {
        if (elementType instanceof RowType) {
            return unsupported();
        }
        if (literals.isEmpty()) {
            return unsupported();
        }

        Map<BitmapGlobalIndexFormat.SerializedKey, Object> distinctLiterals = new LinkedHashMap<>();
        for (Object literal : literals) {
            if (literal == null) {
                return CompletableFuture.completedFuture(
                        Optional.of(GlobalIndexResult.createEmpty()));
            }
            distinctLiterals.put(
                    BitmapGlobalIndexFormat.SerializedKey.fromObject(keySerializer, literal),
                    literal);
        }

        List<CompletableFuture<Optional<GlobalIndexResult>>> futures =
                new ArrayList<>(distinctLiterals.size());
        for (Object literal : distinctLiterals.values()) {
            futures.add(bitmapReader.visitEqual(fieldRef, literal));
        }
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .thenApply(
                        ignored -> {
                            Optional<GlobalIndexResult> result = Optional.empty();
                            for (CompletableFuture<Optional<GlobalIndexResult>> future : futures) {
                                Optional<GlobalIndexResult> current = future.join();
                                if (!current.isPresent()) {
                                    return Optional.empty();
                                }
                                result =
                                        result.isPresent()
                                                ? Optional.of(result.get().and(current.get()))
                                                : current;
                            }
                            return result;
                        });
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitStartsWith(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitEndsWith(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitContains(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitLike(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitLessThan(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitGreaterOrEqual(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitNotEqual(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitLessOrEqual(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitEqual(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitGreaterThan(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitIn(
            FieldRef fieldRef, List<Object> literals) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitNotIn(
            FieldRef fieldRef, List<Object> literals) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitBetween(
            FieldRef fieldRef, Object from, Object to) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitNotBetween(
            FieldRef fieldRef, Object from, Object to) {
        return unsupported();
    }

    @Override
    public void close() throws IOException {
        bitmapReader.close();
    }

    private static CompletableFuture<Optional<GlobalIndexResult>> unsupported() {
        return CompletableFuture.completedFuture(Optional.empty());
    }
}
