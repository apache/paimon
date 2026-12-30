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

package org.apache.paimon.hive.pool;

import org.apache.paimon.client.ClientPool;

import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.thrift.TException;

import static org.assertj.core.api.Assertions.assertThat;

/** A single-client pool that detects nested borrows and clients returned from callbacks. */
public class TestingHiveClientPool implements ClientPool<IMetaStoreClient, TException> {

    private final IMetaStoreClient client;
    private boolean borrowed;

    public TestingHiveClientPool(IMetaStoreClient client) {
        this.client = client;
    }

    @Override
    public <R> R run(Action<R, IMetaStoreClient, TException> action) throws TException {
        assertThat(borrowed).as("Nested HMS client borrow").isFalse();
        borrowed = true;
        try {
            R result = action.run(client);
            assertThat(result).as("HMS client escaped the pool callback").isNotSameAs(client);
            return result;
        } finally {
            borrowed = false;
        }
    }

    @Override
    public void execute(ExecuteAction<IMetaStoreClient, TException> action) throws TException {
        run(
                client -> {
                    action.run(client);
                    return null;
                });
    }

    public boolean isBorrowed() {
        return borrowed;
    }
}
