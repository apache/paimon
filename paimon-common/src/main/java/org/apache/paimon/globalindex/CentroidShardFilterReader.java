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

package org.apache.paimon.globalindex;

import org.apache.paimon.utils.IOFunction;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import java.io.IOException;

/** Reader that can apply an exact, range-relative row-ID filter before opening each shard. */
public interface CentroidShardFilterReader extends GlobalIndexReader {

    void withShardFilter(IOFunction<Integer, RoaringNavigableMap64> filter);

    /** A shared-router filter that returns absolute row IDs within a particular shard's scope. */
    interface FileFilter extends IOFunction<Integer, RoaringNavigableMap64> {

        RoaringNavigableMap64 apply(Integer centroid, Range range) throws IOException;

        @Override
        default RoaringNavigableMap64 apply(Integer centroid) throws IOException {
            throw new UnsupportedOperationException(
                    "Shared centroid filters require a file row range.");
        }
    }
}
