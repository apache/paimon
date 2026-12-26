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

package org.apache.paimon.flink;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.hadoop.HadoopFileIO;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.DataField;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.factories.DynamicTableFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.shaded.com.google.common.collect.ImmutableMap;

import java.io.File;
import java.net.URI;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link AbstractFlinkTableFactory}. */
public class AbstractFlinkTableFactoryTest {

    @Test
    public void testSchemaEquals() {
        innerTest(RowType.of(false), RowType.of(true), true);
        innerTest(RowType.of(false), RowType.of(false, new VarCharType()), false);
        innerTest(
                RowType.of(new LogicalType[] {new VarCharType()}, new String[] {"foo"}),
                RowType.of(new VarCharType()),
                false);
        innerTest(
                new RowType(
                        true,
                        Arrays.asList(
                                new RowType.RowField("foo", new VarCharType(), "comment about foo"),
                                new RowType.RowField("bar", new IntType()))),
                new RowType(
                        false,
                        Arrays.asList(
                                new RowType.RowField("foo", new VarCharType()),
                                new RowType.RowField("bar", new IntType(), "comment about bar"))),
                true);
    }

    @Test
    public void testJobHadoopOptions() throws Exception {
        Path path = new Path("hdfs://job-options/table");
        HadoopFileIO io = new HadoopFileIO(path);
        org.apache.hadoop.conf.Configuration conf = new org.apache.hadoop.conf.Configuration(false);
        conf.setClass("fs.hdfs.impl", TrackingFileSystem.class, FileSystem.class);
        conf.setInt("dfs.replication", 4);
        io.configure(CatalogContext.create(new Options(), conf));
        TableSchema schema =
                new TableSchema(
                        1,
                        Collections.singletonList(
                                new DataField(0, "id", org.apache.paimon.types.DataTypes.INT())),
                        0,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        "");
        FileStoreTable base = FileStoreTableFactory.create(io, path, schema);
        Configuration job = new Configuration();
        String key = "hadoop.dfs.replication";
        job.setString(key, "2");
        Table first = plan(base, job);
        assertThat(first.options()).doesNotContainKey(key);
        first.fileIO().exists(path);
        TrackingFileSystem firstClient = TrackingFileSystem.last;

        job.setString(key, "6");
        Table second = plan(base, job);
        second.fileIO().exists(path);
        TrackingFileSystem secondClient = TrackingFileSystem.last;

        // Plan the disabled table before either plan is serialized or reset.
        job.setString("filesystem.job-level-settings.enabled", "false");
        Table disabled = plan(base, job);
        assertThat(disabled.fileIO()).isSameAs(io);
        assertThat(io.hadoopConf().get("dfs.replication")).isEqualTo("4");
        assertThat(((HadoopFileIO) first.fileIO()).hadoopConf().get("dfs.replication"))
                .isEqualTo("2");
        assertThat(((HadoopFileIO) second.fileIO()).hadoopConf().get("dfs.replication"))
                .isEqualTo("6");
        assertThat(firstClient.getConf().get("dfs.replication")).isEqualTo("2");
        assertThat(secondClient.getConf().get("dfs.replication")).isEqualTo("6");

        assertThat(plan(base, new Configuration()).fileIO()).isSameAs(io);
        second.fileIO().close();
        assertThat(secondClient.closed).isTrue();
        assertThat(firstClient.closed).isFalse();
        first.fileIO().exists(path);
        assertThat(TrackingFileSystem.last).isSameAs(firstClient);
        first.fileIO().close();
    }

    /** Records the client used by each plan before serialization. */
    public static class TrackingFileSystem extends RawLocalFileSystem {
        private static TrackingFileSystem last;
        private boolean closed;

        @Override
        public boolean exists(org.apache.hadoop.fs.Path path) {
            last = this;
            return true;
        }

        @Override
        public void close() throws java.io.IOException {
            closed = true;
            super.close();
        }
    }

    @Test
    public void testStandaloneHadoopClient(@TempDir java.nio.file.Path dir) throws Exception {
        new FileSystemSchemaManager(LocalFileIO.create(), new Path(dir.toUri()))
                .createTable(
                        org.apache.paimon.schema.Schema.newBuilder()
                                .column("id", org.apache.paimon.types.DataTypes.INT())
                                .build());
        URI uri = URI.create("hdfs://standalone-job" + dir.toUri().getPath());
        Map<String, String> options = new HashMap<>();
        options.put("connector", "paimon");
        options.put("path", uri.toString());
        options.put("hadoop.fs.hdfs.impl", TestFileSystem.class.getName());
        options.put("hadoop.dfs.replication", "2");
        ResolvedSchema schema =
                ResolvedSchema.physical(
                        new String[] {"id"},
                        new org.apache.flink.table.types.DataType[] {DataTypes.INT()});
        CatalogTable origin =
                CatalogTable.newBuilder()
                        .schema(Schema.newBuilder().fromResolvedSchema(schema).build())
                        .options(options)
                        .build();
        Configuration job = new Configuration();
        job.setString("hadoop.dfs.replication", "6");
        DynamicTableFactory.Context context =
                new FactoryUtil.DefaultDynamicTableContext(
                        ObjectIdentifier.of("p", "default", "t"),
                        new ResolvedCatalogTable(origin, schema),
                        new HashMap<>(),
                        job,
                        getClass().getClassLoader(),
                        false);
        Table table = new FlinkTableFactory().buildPaimonTable(context);
        assertThat(((HadoopFileIO) table.fileIO()).hadoopConf().get("dfs.replication"))
                .isEqualTo("6");
        org.apache.hadoop.conf.Configuration defaults =
                new org.apache.hadoop.conf.Configuration(false);
        defaults.setClass("fs.hdfs.impl", TestFileSystem.class, FileSystem.class);
        defaults.setInt("dfs.replication", 4);
        try (FileSystem shared = FileSystem.get(uri, defaults)) {
            assertThat(shared.getConf().getInt("dfs.replication", -1)).isEqualTo(4);
        }
    }

    /** Expose local schema files under a test Hadoop authority. */
    public static class TestFileSystem extends RawLocalFileSystem {
        @Override
        public URI getUri() {
            return URI.create("hdfs://standalone-job/");
        }

        @Override
        public File pathToFile(org.apache.hadoop.fs.Path path) {
            return new File(path.toUri().getPath());
        }
    }

    private Table plan(FileStoreTable base, Configuration job) {
        ResolvedSchema schema =
                ResolvedSchema.physical(
                        new String[] {"id"},
                        new org.apache.flink.table.types.DataType[] {DataTypes.INT()});
        DataCatalogTable origin =
                new DataCatalogTable(
                        base,
                        Schema.newBuilder().fromResolvedSchema(schema).build(),
                        Collections.emptyList(),
                        base.options(),
                        "",
                        Collections.emptyMap());
        return new FlinkTableFactory()
                .buildPaimonTable(
                        new FactoryUtil.DefaultDynamicTableContext(
                                ObjectIdentifier.of("p", "default", "t"),
                                new ResolvedCatalogTable(origin, schema),
                                new HashMap<>(),
                                job,
                                getClass().getClassLoader(),
                                false));
    }

    @Test
    public void testGetDynamicOptions() {
        Configuration configuration = new Configuration();
        configuration.setString("k1", "v2");
        ObjectIdentifier identifier = ObjectIdentifier.of("catalog1", "db", "T");
        DynamicTableFactory.Context context =
                new FactoryUtil.DefaultDynamicTableContext(
                        identifier,
                        null,
                        new HashMap<>(),
                        configuration,
                        AbstractFlinkTableFactoryTest.class.getClassLoader(),
                        false);
        Map<String, String> options = AbstractFlinkTableFactory.getDynamicConfigOptions(context);
        assertThat(options).isEqualTo(ImmutableMap.of("k1", "v2"));

        configuration = new Configuration();
        configuration.setString("k1", "v2");
        configuration.setString("k3", "v3");
        configuration.setString("paimon.catalog1.db.T.k1", "v1");
        configuration.setString("paimon.*.db.*.k2", "v2");
        identifier = ObjectIdentifier.of("catalog1", "db", "T");
        context =
                new FactoryUtil.DefaultDynamicTableContext(
                        identifier,
                        null,
                        new HashMap<>(),
                        configuration,
                        AbstractFlinkTableFactoryTest.class.getClassLoader(),
                        false);
        options = AbstractFlinkTableFactory.getDynamicConfigOptions(context);
        assertThat(options).isEqualTo(ImmutableMap.of("k1", "v1", "k2", "v2", "k3", "v3"));
    }

    private void innerTest(RowType r1, RowType r2, boolean expectEquals) {
        assertThat(AbstractFlinkTableFactory.schemaEquals(r1, r2)).isEqualTo(expectEquals);
    }
}
