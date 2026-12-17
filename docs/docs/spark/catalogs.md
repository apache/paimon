---
title: "Catalogs"
---

<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Catalogs

Configure the connector JAR and `PaimonSparkSessionExtensions` as shown in
[Quick Start](./quick-start#setup) before using the snippets below. The `...` in each shell
command stands for those common startup arguments.

## Create Catalog

Choose a metastore for your Paimon catalog:

* `filesystem` metastore (default), which stores both metadata and table files in filesystems.
* `hive` metastore, which additionally stores metadata in Hive metastore. Users can directly access the tables from Hive.
* `jdbc` metastore, which additionally stores metadata in a relational database.
* `rest` metastore, which accesses a remote catalog service over HTTP.

See [CatalogOptions](../maintenance/configurations#catalogoptions) for detailed options when creating a catalog.

### Create Filesystem Catalog

The following shell command registers a Paimon catalog named `paimon`. Metadata and table files are stored under `hdfs:///path/to/warehouse`.

```bash
spark-sql ... \
    --conf spark.sql.catalog.paimon=org.apache.paimon.spark.SparkCatalog \
    --conf spark.sql.catalog.paimon.warehouse=hdfs:///path/to/warehouse
```

You can define any default table options with the prefix `spark.sql.catalog.paimon.table-default.` for tables created in the catalog.

After `spark-sql` is started, you can switch to the `default` database of the `paimon` catalog with the following SQL.

```sql
USE paimon.default;
```

### Creating Hive Catalog

By using Paimon Hive catalog, changes to the catalog will directly affect the corresponding Hive metastore. Tables created in such catalog can also be accessed directly from Hive.

To use Hive catalog, database, table, and field names must be lowercase.

Your Spark installation should be able to detect, or already contains Hive dependencies. See [Spark Hive Tables](https://spark.apache.org/docs/latest/sql-data-sources-hive-tables.html) for more information.

The following shell command registers a Paimon Hive catalog named `paimon`. Metadata and table files are stored under `hdfs:///path/to/warehouse`. In addition, metadata is also stored in Hive metastore.

```bash
spark-sql ... \
    --conf spark.sql.catalog.paimon=org.apache.paimon.spark.SparkCatalog \
    --conf spark.sql.catalog.paimon.warehouse=hdfs:///path/to/warehouse \
    --conf spark.sql.catalog.paimon.metastore=hive \
    --conf spark.sql.catalog.paimon.uri=thrift://<hive-metastore-host-name>:<port>
```

You can define any default table options with the prefix `spark.sql.catalog.paimon.table-default.` for tables created in the catalog.

After `spark-sql` is started, you can switch to the `default` database of the `paimon` catalog with the following SQL.

```sql
USE paimon.default;
```

To share Spark's built-in catalog with non-Paimon tables, see [SparkGenericCatalog](#sparkgenericcatalog).

**Synchronizing Partitions into Hive Metastore**

By default, Paimon does not synchronize newly created partitions into Hive metastore. Users will see an unpartitioned table in Hive. Partition push-down will be carried out by filter push-down instead.

If you want to see a partitioned table in Hive and also synchronize newly created partitions into Hive metastore, please set the table property `metastore.partitioned-table` to true. Also see [CoreOptions](../maintenance/configurations#coreoptions).

### Creating JDBC Catalog

The JDBC catalog stores catalog metadata in a relational database such as SQLite, MySQL, or PostgreSQL.

Currently, lock configuration is only supported for MySQL, PostgreSQL, and SQLite. If you are using a different type of database for catalog storage, please do not configure `lock.enabled`.

Add the JDBC driver for your database to Spark's classpath along with the Paimon connector.

| database type | Bundle Name          | SQL Client JAR                                                             |
|:--------------|:---------------------|:---------------------------------------------------------------------------|
| mysql         | mysql-connector-java | [Download](https://mvnrepository.com/artifact/mysql/mysql-connector-java)  |
| postgres      | postgresql           | [Download](https://mvnrepository.com/artifact/org.postgresql/postgresql)   |

JDBC catalog supports persistent Paimon views. View metadata is stored in the automatically created
`paimon_views` table in the catalog database.

Within a single database, a name cannot be used by both a table and a view; all writers
(`createTable`, `renameTable`, `createView`, `renameView`) reject conflicting identifiers. See
[Views](../concepts/views#jdbc-catalog-notes) for upgrade-time permissions, single-process locking
semantics, and database visibility details.

```bash
spark-sql ... \
    --conf spark.sql.catalog.paimon=org.apache.paimon.spark.SparkCatalog \
    --conf spark.sql.catalog.paimon.warehouse=hdfs:///path/to/warehouse \
    --conf spark.sql.catalog.paimon.metastore=jdbc \
    --conf spark.sql.catalog.paimon.uri=jdbc:mysql://<host>:<port>/<databaseName> \
    --conf spark.sql.catalog.paimon.jdbc.user=... \
    --conf spark.sql.catalog.paimon.jdbc.password=...

```

```sql
USE paimon.default;
```
### Creating REST Catalog

The REST catalog sends catalog operations to a remote service. Choose the authentication
method configured by that service. The provider key is spelled `bear` for bearer tokens.

#### Bearer Token
```bash
spark-sql ... \
    --conf spark.sql.catalog.paimon=org.apache.paimon.spark.SparkCatalog \
    --conf spark.sql.catalog.paimon.metastore=rest \
    --conf spark.sql.catalog.paimon.uri=<catalog server url> \
    --conf spark.sql.catalog.paimon.token.provider=bear \
    --conf spark.sql.catalog.paimon.token=<token>

```

#### DLF Access Key
```bash
spark-sql ... \
    --conf spark.sql.catalog.paimon=org.apache.paimon.spark.SparkCatalog \
    --conf spark.sql.catalog.paimon.metastore=rest \
    --conf spark.sql.catalog.paimon.uri=<catalog server url> \
    --conf spark.sql.catalog.paimon.token.provider=dlf \
    --conf spark.sql.catalog.paimon.dlf.access-key-id=<access-key-id> \
    --conf spark.sql.catalog.paimon.dlf.access-key-secret=<access-key-secret>

```

#### DLF STS Token
```bash
spark-sql ... \
    --conf spark.sql.catalog.paimon=org.apache.paimon.spark.SparkCatalog \
    --conf spark.sql.catalog.paimon.metastore=rest \
    --conf spark.sql.catalog.paimon.uri=<catalog server url> \
    --conf spark.sql.catalog.paimon.token.provider=dlf \
    --conf spark.sql.catalog.paimon.dlf.access-key-id=<access-key-id> \
    --conf spark.sql.catalog.paimon.dlf.access-key-secret=<access-key-secret> \
    --conf spark.sql.catalog.paimon.dlf.security-token=<security-token>

```

```sql
USE paimon.default;
```

#### Nested namespaces

Spark resolves multi-level namespaces automatically for REST catalogs. The REST
service must accept dots in database names. Other catalog types continue to use
a single database name between the catalog and the table.

```sql
CREATE NAMESPACE paimon.sales.cn;
CREATE TABLE paimon.sales.cn.orders (id INT) USING paimon;
SHOW NAMESPACES IN paimon.sales;  -- sales.cn
USE paimon.sales.cn;
ALTER TABLE orders RENAME TO recent_orders;
SELECT * FROM paimon.sales.cn.recent_orders;
```

Spark sends the database name `sales.cn` and the table name `recent_orders` as separate
fields. The REST service supplies the table location, which can be a UUID-based path.
Existing dotted database names work without a migration. Both
`paimon.sales.cn.recent_orders` and `` paimon.`sales.cn`.recent_orders `` refer
to the same table. [PyPaimon](../pypaimon/catalogs#nested-namespaces) uses the
same database and table names.

Table-specific Spark settings use the same naming rules. Quote a table name
that contains a literal dot with backticks. These settings select different
snapshots for two separate tables.

```scala
spark.conf.set("spark.paimon.paimon.sales.cn.orders.scan.snapshot-id", "1")
spark.conf.set("spark.paimon.paimon.sales.`cn.orders`.scan.snapshot-id", "2")
```

In Java, use `Identifier.create("sales.cn", "orders")` when the two names are available,
or `Identifier.fromString("sales.cn.orders", true)` for a multi-level string. The
single-argument parser keeps the first dot as the boundary so that existing object
names containing dots still work. Use `table.identifier()` to retrieve the original
identifier from a loaded table.

The REST catalog uses the same boundary for `blob-descriptor.source-table`.
For example, `media.cn.images` selects table `images` in `media.cn`, while
`` media.`cn.images` `` selects table `cn.images` in `media`.

Table-valued functions use the full current namespace for an unqualified table.
After `USE paimon.sales.cn`, the arguments `'orders'`, `'sales.cn.orders'` and
`'paimon.sales.cn.orders'` select the same table in `paimon_incremental_query`.
The cleanup procedures `remove_orphan_files` and `remove_orphan_blobs` accept
both `'sales.cn.*'` and `'paimon.sales.cn.*'`. In these arguments, two parts
always mean `database.table` or `database.*`, even if the database name matches
a catalog. With three or more parts, a registered catalog takes precedence.
If that catalog fails to load, the operation fails. To select a local database
whose first component matches a catalog, quote the full database name or include
the catalog explicitly.

Spark uses the current catalog and namespace when you create or replace a REST
catalog view, or add or update its Spark query with `sys.alter_view_dialect`.
Spark records the source tables, persistent Paimon functions and their table
arguments, including functions in `LATERAL VIEW`, time travel queries and
constant table and function names in `IDENTIFIER(...)`. For example, after
`USE paimon.sales.cn`, a view using `IDENTIFIER('sys.max_pt')('orders')`
keeps reading `paimon.sales.cn.orders` when the reader switches databases.
File references such as
`` parquet.`/data/orders` `` keep their original paths. A persistent view cannot
depend on a temporary function, a session temporary view or a global temporary view.
This also applies when a temporary function overrides a Spark built-in. Queries
against an existing view keep using the original built-in.

`SHOW CREATE TABLE` includes the qualified view name, query and any properties
needed to replay the DDL after switching catalogs. Spark quotes generated
identifiers so namespace components such as `order` also work when ANSI
reserved keywords are enforced. Keep these properties when
recreating the view. New views and materialized views keep their source tables
even if a catalog with the same name as a namespace is registered later.
Register each source catalog under its original name in the reading or refreshing
session. This includes the view's own catalog when the query references a local
table, even if you access the view through another alias for the same REST
warehouse. A missing source catalog causes the query or refresh to fail.
Older definitions without recorded dependencies still
use the catalogs registered in the reader's session. For views with no recorded
creation context, Spark resolves unqualified tables relative to the view.

Materialized views and Spark 4.2 semantic views resolve unqualified sources
relative to the view itself. Ossie semantic views only accept sources in their
own catalog. In a model in `paimon.sales.cn`, the source names `orders`,
`sales.cn.orders` and `paimon.sales.cn.orders` all refer to the same table,
even if the reader has registered another catalog named `sales`.

`SHOW NAMESPACES` lists immediate children. A parent such as `sales` is visible even
if only `sales.cn` exists. You can use `USE` and `SHOW NAMESPACES` on this implicit
parent. The parent has no tables, views or functions of its own.

To store tables directly in `sales`, run `CREATE NAMESPACE IF NOT EXISTS paimon.sales`.
This preserves its children and skips creation if the database already exists.
Keep `PaimonSparkSessionExtensions` enabled for `SHOW VIEWS` and for creating a
database from an implicit parent. Without the extension, Spark treats the parent
as an existing database and skips `CREATE NAMESPACE IF NOT EXISTS`.
Drop child namespaces first, even when using `CASCADE`.

When moving a table with `RENAME TO`, use an existing database in the same catalog.
If the first part of a namespace is also a registered catalog, include the catalog
name explicitly, for example `RENAME TO paimon.paimon.sales.orders`. A target
without a namespace keeps the table in its current database. Enable
`PaimonSparkSessionExtensions` to resolve catalog-qualified rename targets.
Without the extension, SparkCatalog rejects ambiguous targets. You can also
quote an entire dotted database name, as in `` RENAME TO `sales.cn`.orders ``.

Blob views that reference a dotted database use version 2 of `BlobViewStruct`.
Upgrade readers before writing these references. References to single-level databases
continue to use version 1, including when the table name contains dots.

## SparkGenericCatalog

When starting `spark-sql`, use the following command to register Paimon's Spark Generic catalog to replace Spark
default catalog `spark_catalog`. (default warehouse is Spark `spark.sql.warehouse.dir`)

Currently, it is only recommended to use `SparkGenericCatalog` in the case of Hive metastore, Paimon will infer
Hive conf from Spark session, you just need to configure Spark's Hive conf.

```bash
spark-sql ... \
    --conf spark.sql.catalog.spark_catalog=org.apache.paimon.spark.SparkGenericCatalog \
    --conf spark.sql.extensions=org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions
```

Using `SparkGenericCatalog`, you can use Paimon tables in this Catalog or non-Paimon tables such as Spark's csv,
parquet, Hive tables, etc.

Use `USING paimon` when creating a Paimon table in `SparkGenericCatalog`:

```sql
CREATE TABLE my_table (k INT, v STRING)
USING paimon
TBLPROPERTIES ('primary-key' = 'k');
```

## Next Steps

See [Configuration](./configuration) for option scopes, and [Create Tables, Views, and Tags](./sql-ddl)
for SQL DDL.
