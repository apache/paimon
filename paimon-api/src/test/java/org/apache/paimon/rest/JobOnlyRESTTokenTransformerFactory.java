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

import org.apache.paimon.options.Options;

import java.util.Collections;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Transformer factory that is not registered in any service file on the test classpath. {@link
 * RESTTokenTransformerFactoryTest} defines it in a job class loader to simulate a plugin shipped
 * only with a job.
 */
public class JobOnlyRESTTokenTransformerFactory implements RESTTokenTransformerFactory {

    /** Instances created by service loading, i.e. how often the job class loader was scanned. */
    public static final AtomicInteger INSTANCES = new AtomicInteger();

    public JobOnlyRESTTokenTransformerFactory() {
        INSTANCES.incrementAndGet();
    }

    @Override
    public String identifier() {
        return "job-only-test";
    }

    @Override
    public RESTTokenTransformer create(Options options) {
        String definedBy =
                JobOnlyRESTTokenTransformerFactory.class.getClassLoader().getClass().getName();
        return (id, path, token) -> Collections.singletonMap("defined-by", definedBy);
    }
}
