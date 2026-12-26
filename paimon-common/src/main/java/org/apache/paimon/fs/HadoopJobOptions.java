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

package org.apache.paimon.fs;

import java.util.Map;

/** Hadoop configuration passed through the job's FileIO runtime context. */
public final class HadoopJobOptions {
    public static final String PREFIX = "hadoop.";
    public static final String ISOLATE_CLIENT = "internal.hadoop.isolate-client";

    private HadoopJobOptions() {}

    public static boolean isPresent(Map<String, String> context) {
        return context.keySet().stream().anyMatch(key -> key.startsWith(PREFIX));
    }
}
