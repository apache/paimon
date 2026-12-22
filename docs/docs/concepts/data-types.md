---
title: "Data Types"
sidebar_position: 8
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

# Data Types

A data type describes the logical values a table field can hold. Use these types when defining a
[schema](./spec/schema.md). The compute engine's SQL syntax and supported mappings can differ from
Paimon's type model.

This reference describes logical types. See [File Format](./spec/fileformat.md) for their physical
representation in each storage format, and [Flink DDL](../flink/sql-ddl.md) or
[Spark DDL](../spark/sql-ddl.md) for engine-specific table definitions.

## Logical Type Reference

Choose a type family:

- [Boolean and numeric](#boolean-and-numeric-types)
- [Character and binary](#character-and-binary-types)
- [Date and time](#date-and-time-types)
- [Collections and rows](#collection-and-row-types)
- [Spatial](#spatial-types)
- [Multimodal](#multimodal-types)

## Boolean and Numeric Types

| Type | Description and constraints |
| --- | --- |
| <code>BOOLEAN</code> | Data type of a boolean with a (possibly) three-valued logic of TRUE, FALSE, and UNKNOWN. |
| <code>TINYINT</code> | Data type of a 1-byte signed integer with values from -128 to 127. |
| <code>SMALLINT</code> | Data type of a 2-byte signed integer with values from -32,768 to 32,767. |
| <code>INT</code> | Data type of a 4-byte signed integer with values from -2,147,483,648 to 2,147,483,647. |
| <code>BIGINT</code> | Data type of an 8-byte signed integer with values from -9,223,372,036,854,775,808 to 9,223,372,036,854,775,807. |
| <code>FLOAT</code> | Data type of a 4-byte single precision floating point number.<br><br> Compared to the SQL standard, the type does not take parameters. |
| <code>DOUBLE</code> | Data type of an 8-byte double precision floating point number. |
| <code>DECIMAL</code><br> <code>DECIMAL(p)</code><br> <code>DECIMAL(p, s)</code> | A fixed-precision decimal number. Precision <code>p</code> is the total number of digits, from 1 to 76. Scale <code>s</code> is the number of digits to the right of the decimal point, from 0 to <code>p</code>. The defaults are <code>p = 10</code> and <code>s = 0</code>. |

`DECIMAL(76, 38)` holds up to 38 digits on each side of the decimal point.
For precision above 38, use a file format such as Parquet, Avro, or ROW. ORC limits decimal
precision to 38. Flink SQL and Spark SQL read decimals with precision above 38 as `STRING`,
preserving the full value and trailing fractional zeros. Comparisons and sorting in these
engines use string order.

### High-precision decimals in Flink SQL and Spark SQL

In a Paimon catalog, declare a top-level `STRING` column with the comment directive
`__DECIMAL_FIELD;precision,scale`. Use a precision from 39 to 76 and a scale from 0 to the
precision. You can append a semicolon and a column description.

```sql
CREATE TABLE orders (
    id BIGINT,
    amount STRING NOT NULL COMMENT '__DECIMAL_FIELD;76,38; order amount',
    balance STRING COMMENT '__DECIMAL_FIELD;50,20'
);
```

Paimon stores `amount` as `DECIMAL(76, 38) NOT NULL` with the description `order amount`.
`SHOW CREATE TABLE` restores the directive so you can reuse the column definitions. When
creating a new table in a filesystem catalog, omit the original table's path.

You can also add a column to an existing table. Changing an existing column's comment cannot
change its type.

```sql
-- Flink SQL
ALTER TABLE orders ADD tax STRING COMMENT '__DECIMAL_FIELD;76,38';

-- Spark SQL
ALTER TABLE orders ADD COLUMN tax STRING COMMENT '__DECIMAL_FIELD;76,38';
```

To write to a high-precision decimal column from Flink SQL or Spark SQL, supply
a `STRING` value. Paimon converts the string directly to the column's declared precision and
scale, rounding excess fractional digits with `HALF_UP`. Invalid decimal strings and values
that overflow after rounding fail the write. SQL `NULL` stays null.

Spark SQL with Paimon extensions converts a static partition assignment such as
`PARTITION (amount='1')` to the stored scale. A DataFrame overwrite predicate must use the
exact string returned on read. For example, use `'1.00'` for a value of one at scale 2.
Paimon rejects a predicate such as `amount = '1'` to avoid overwriting unrelated rows.

For a high-precision decimal MAP key, distinct input strings must remain distinct after
conversion, including when the decimal is part of a composite key. For example, writing both
`'1'` and `'1.00'` as keys of the same `MAP<DECIMAL(40, 2), STRING>` fails.

A bucket key cannot cross the precision 38 boundary or change the scale of a high-precision
decimal. Either change can assign existing keys to different buckets. Hive bucket hashing
does not support high-precision decimal keys. Iceberg metadata publishing requires all
decimal precisions in the current schema and its history to be at most 38.

## Character and Binary Types

| Type | Description and constraints |
| --- | --- |
| <code>CHAR</code><br> <code>CHAR(n)</code> | Data type of a fixed-length character string.<br><br> The type can be declared using CHAR(n) where n is the number of code points. n must have a value between 1 and 2,147,483,647 (both inclusive). If no length is specified, n is equal to 1. |
| <code>VARCHAR</code><br> <code>VARCHAR(n)</code><br><br> <code>STRING</code> | Data type of a variable-length character string.<br><br> The type can be declared using VARCHAR(n) where n is the maximum number of code points. n must have a value between 1 and 2,147,483,647 (both inclusive). If no length is specified, n is equal to 1. <br><br> STRING is a synonym for VARCHAR(2147483647). |
| <code>BINARY</code><br> <code>BINARY(n)</code><br><br> | Data type of a fixed-length binary string (=a sequence of bytes).<br><br> The type can be declared using BINARY(n) where n is the number of bytes. n must have a value between 1 and 2,147,483,647 (both inclusive). If no length is specified, n is equal to 1. |
| <code>VARBINARY</code><br> <code>VARBINARY(n)</code><br><br> <code>BYTES</code> | Data type of a variable-length binary string (=a sequence of bytes).<br><br> The type can be declared using VARBINARY(n) where n is the maximum number of bytes. n must have a value between 1 and 2,147,483,647 (both inclusive). If no length is specified, n is equal to 1.<br><br> BYTES is a synonym for VARBINARY(2147483647). |

## Date and Time Types

| Type | Description and constraints |
| --- | --- |
| <code>DATE</code> | Data type of a date consisting of year-month-day with values ranging from 0000-01-01 to 9999-12-31.<br><br> Compared to the SQL standard, the range starts at year 0000. |
| <code>TIME</code><br> <code>TIME(p)</code> | Data type of a time without time zone consisting of `hour:minute:second[.fractional]` with up to nanosecond precision and values ranging from 00:00:00.000000000 to 23:59:59.999999999.<br><br> The type can be declared using TIME(p) where p is the number of digits of fractional seconds (precision). p must have a value between 0 and 9 (both inclusive). If no precision is specified, p is equal to 0. |
| <code>TIMESTAMP</code><br> <code>TIMESTAMP(p)</code> | Data type of a timestamp without time zone consisting of year-month-day `hour:minute:second[.fractional]` with up to nanosecond precision and values ranging from 0000-01-01 00:00:00.000000000 to 9999-12-31 23:59:59.999999999.<br><br> The type can be declared using TIMESTAMP(p) where p is the number of digits of fractional seconds (precision). p must have a value between 0 and 9 (both inclusive). If no precision is specified, p is equal to 6. |
| <code>TIMESTAMP WITH LOCAL TIME ZONE</code><br> <code>TIMESTAMP(p) WITH LOCAL TIME ZONE</code> | Data type of a timestamp with local time zone consisting of year-month-day `hour:minute:second[.fractional]` zone with up to nanosecond precision and values ranging from 0000-01-01 00:00:00.000000000 +14:59 to 9999-12-31 23:59:59.999999999 -14:59.<br><br> This type fills the gap between time zone free and time zone mandatory timestamp types by allowing the interpretation of UTC timestamps according to the configured session time zone. A conversion from and to int describes the number of seconds since epoch. A conversion from and to long describes the number of milliseconds since epoch. |

## Collection and Row Types

| Type | Description and constraints |
| --- | --- |
| <code>ARRAY&lt;t&gt;</code> | Data type of an array of elements with same subtype.<br><br> Compared to the SQL standard, the maximum cardinality of an array cannot be specified but is fixed at 2,147,483,647. Also, any valid type is supported as a subtype.<br><br> The type can be declared using ARRAY&lt;t&gt; where t is the data type of the contained elements. |
| <code>MAP&lt;kt, vt&gt;</code> | Data type of an associative array that maps keys (including NULL) to values (including NULL). A map cannot contain duplicate keys; each key can map to at most one value.<br><br> There is no restriction of element types; it is the responsibility of the user to ensure uniqueness.<br><br> The type can be declared using MAP&lt;kt, vt&gt; where kt is the data type of the key elements and vt is the data type of the value elements. |
| <code>MULTISET&lt;t&gt;</code> | Data type of a multiset (=bag). Unlike a set, it allows for multiple instances for each of its elements with a common subtype. Each unique value (including NULL) is mapped to some multiplicity.<br><br> There is no restriction of element types; it is the responsibility of the user to ensure uniqueness.<br><br> The type can be declared using MULTISET&lt;t&gt; where t is the data type of the contained elements. |
| <code>ROW&lt;n0 t0, n1 t1, ...&gt;</code><br> <code>ROW&lt;n0 t0 'd0', n1 t1 'd1', ...&gt;</code> | Data type of a sequence of fields.<br><br> A field consists of a field name, field type, and an optional description. The most specific type of a row of a table is a row type. In this case, each column of the row corresponds to the field of the row type that has the same ordinal position as the column.<br><br> Compared to the SQL standard, an optional field description simplifies the handling with complex structures.<br><br> A row type is similar to the STRUCT type known from other non-standard-compliant frameworks.<br><br> The type can be declared using ROW&lt;n0 t0 'd0', n1 t1 'd1', ...&gt; where n is the unique name of a field, t is the logical type of a field, d is the description of a field. |

## Spatial Types

| Type | Description and constraints |
| --- | --- |
| <code>GEOMETRY</code><br> <code>GEOMETRY(crs)</code> | Data type of a planar geometry encoded as OGC Well-Known Binary (WKB).<br><br> The optional crs identifies the coordinate reference system. The default is OGC:CRS84. |
| <code>GEOGRAPHY</code><br> <code>GEOGRAPHY(crs)</code><br> <code>GEOGRAPHY(crs, algorithm)</code> | Data type of a geography whose edges are interpolated on the surface of the coordinate reference system, encoded as OGC Well-Known Binary (WKB).<br><br> The default crs is OGC:CRS84 and the default edge interpolation algorithm is spherical. Supported algorithms are spherical, vincenty, thomas, andoyer, and karney. |

## Multimodal Types

| Type | Description and constraints |
| --- | --- |
| <code>VARIANT</code> | Data type of semi-structured data.<br><br> Designed for storing any semi-structured data, including ARRAY, MAP, and scalar types. VARIANT can only store MAP types with keys of type STRING.<br><br> Note: Requires Flink 2.0+ and Spark 4.0+. |
| <code>BLOB</code> | Data type of a binary large object.<br><br> Designed for storing large binary data such as images, videos, audio files, and other multimodal data. Unlike BYTES type which stores data inline, BLOB stores large binary data in separate files and maintains references to them, providing better performance for large objects.<br><br> Note: Managed BLOB storage in append tables requires 'row-tracking.enabled' and 'data-evolution.enabled' to be set to true. Primary-key managed BLOB storage does not require these options and has separate merge-engine and changelog requirements. See [BLOB storage for append tables](../multimodal-table/blob.mdx) and [BLOB storage for primary-key tables](../primary-key-table/blob-storage.md) for details. |
| <code>VECTOR&lt;t, n&gt;</code> | Data type of a fixed-length dense vector.<br><br> Paimon supports defining columns of type VECTOR&lt;t, n&gt;, where t is the element type and n is the vector dimension. t must be one of BOOLEAN, TINYINT, SMALLINT, INT, BIGINT, FLOAT, DOUBLE. n must have a value between 1 and 2,147,483,647 (both inclusive). If a vector value is not null, its elements cannot be null.<br><br> A VECTOR column cannot be used as a primary key column, a partition column, or for sorting.<br><br> Note: Dedicated vector file storage requires 'vector.file.format', 'row-tracking.enabled' and 'data-evolution.enabled'. See [Vector Storage](../multimodal-table/vector.mdx) for details. |
