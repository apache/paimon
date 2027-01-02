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

package org.apache.paimon.catalog;

import org.apache.paimon.fs.local.LocalFileIOLoader;
import org.apache.paimon.options.Options;
import org.apache.paimon.utils.InstantiationUtil;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link CatalogContext}. */
class CatalogContextTest {

    @Test
    void testNameIsLocalToRegistration() throws Exception {
        CatalogContext context = CatalogContext.create(new Options());
        CatalogContext named = context.withName("prod");
        CatalogContext alias = named.withName("alias");

        assertThat(context.name()).isNull();
        assertThat(named.name()).isEqualTo("prod");
        assertThat(alias.name()).isEqualTo("alias");
        assertThat(alias.options().toMap()).isEmpty();
        assertThat(InstantiationUtil.clone(named).name()).isEqualTo("prod");
    }

    @Test
    void testCopyWithOptionsPreservesContext() {
        Configuration conf = new Configuration(false);
        LocalFileIOLoader prefer = new LocalFileIOLoader();
        LocalFileIOLoader fallback = new LocalFileIOLoader();
        CatalogContext context =
                CatalogContext.create(new Options(), conf, prefer, fallback).withName("prod");
        Options options = new Options();
        options.set("key", "value");

        CatalogContext copy = context.copyWithOptions(options);
        assertThat(context.options().toMap()).isEmpty();
        assertThat(copy.options().get("key")).isEqualTo("value");
        assertThat(copy.name()).isEqualTo("prod");
        assertThat(copy.hadoopConf()).isSameAs(conf);
        assertThat(copy.preferIO()).isSameAs(prefer);
        assertThat(copy.fallbackIO()).isSameAs(fallback);
    }
}
