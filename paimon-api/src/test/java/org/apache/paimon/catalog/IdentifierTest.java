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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

/** Tests for parsing qualified object names. */
class IdentifierTest {

    @Test
    void testMultiLevelNamespaceIsOptIn() {
        String name = "sales.cn.orders";
        assertThat(Identifier.fromString(name)).isEqualTo(Identifier.create("sales", "cn.orders"));
        assertThat(Identifier.fromString(name, false)).isEqualTo(Identifier.fromString(name));
        assertThat(Identifier.fromString(name, true))
                .isEqualTo(Identifier.create("sales.cn", "orders"));
        assertThat(Identifier.fromString("db.table", true))
                .isEqualTo(Identifier.fromString("db.table"));
        assertThat(Identifier.fromString("sales.`cn.orders`", true))
                .isEqualTo(Identifier.create("sales", "cn.orders"));
        assertThat(Identifier.fromString("`sales.cn`.`we``ird.v1`$branch_release.v1", true))
                .isEqualTo(new Identifier("sales.cn", "we`ird.v1", "release.v1"));
        assertThat(Identifier.fromString("sales.cn.orders$branch_release.v1$snapshots", true))
                .isEqualTo(new Identifier("sales.cn", "orders", "release.v1", "snapshots"));
        assertThat(Identifier.fromString("sales.eu.fr.orders$branch_dev$snapshots", true))
                .isEqualTo(new Identifier("sales.eu.fr", "orders", "dev", "snapshots"));
    }

    @Test
    void testOnlyDefaultBranchIsOmitted() {
        assertThat(new Identifier("sales", "orders", "main", "snapshots"))
                .isEqualTo(Identifier.create("sales", "orders$snapshots"));
        assertThat(new Identifier("sales", "orders", "MAIN", "snapshots"))
                .isEqualTo(Identifier.create("sales", "orders$branch_MAIN$snapshots"));
    }

    @Test
    void testLegacyParserPreservesEmptyBranch() {
        String name = "sales.orders$branch_";
        assertThat(Identifier.fromString(name))
                .isEqualTo(Identifier.create("sales", "orders$branch_"));
        assertThat(Identifier.fromString(name, false)).isEqualTo(Identifier.fromString(name));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "sales.cn.orders$branch_",
                "sales.cn.orders$branch_ ",
                "sales.cn.orders$branch_$snapshots",
                "sales.cn.`orders.v1`$branch_",
                "sales.`cn.orders`$branch_``",
                "sales.`cn.orders$branch_ `",
                "sales.`cn.orders`$branch_` `$snapshots",
                "sales.$branch_dev",
                "`sales`.$branch_dev",
                "sales.``$branch_dev",
                "sales.$snapshots"
            })
    void testMultiLevelNameRequiresTableAndExplicitBranch(String name) {
        assertThatIllegalArgumentException().isThrownBy(() -> Identifier.fromString(name, true));
    }

    @Test
    void testInvalidMultiLevelName() {
        for (String name :
                new String[] {
                    "orders", ".orders", "sales..orders", "sales.cn.", "sales.`cn.orders"
                }) {
            assertThatIllegalArgumentException()
                    .isThrownBy(() -> Identifier.fromString(name, true));
        }
    }
}
