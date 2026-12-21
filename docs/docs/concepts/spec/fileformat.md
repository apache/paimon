---
title: "File Format"
sidebar_position: 7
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

# File Format

Paimon stores records in files using the configured `file.format`. Parquet is the default.
Choose a format supported by your table features and the engines that will read the table.

Use this page for format-specific type mappings and configuration. The
[Data Files](./datafile) specification describes the surrounding partition, bucket, and record
layout; [Data Types](../data-types) describes Paimon's logical types.

| Format | Reference |
| --- | --- |
| [Parquet](#parquet) | Default columnar format and type mappings |
| [Avro](#avro) | Row-oriented format and type mappings |
| [ORC](#orc) | Columnar format and type mappings |
| [CSV](#csv) | Delimited text and type mappings |
| [Text](#text) | Text records and line delimiters |
| [JSON](#json) | JSON records and type mappings |
| [Lance](#lance) | Format integration for ML and vector workloads |
| [Vortex](#vortex) | Columnar format integration |
| [Mosaic](#mosaic) | Column bucketing for wide tables |
| [Row](#row) | Row-oriented blocks with row-number lookup; see the [binary specification](./rowformat) |
| [BLOB](#blob) | Binary-object storage and [video](#video) handling |

## Parquet

Parquet is the default file format for Paimon.

The following table lists the type mapping from Paimon type to Parquet type.

| Paimon Type | Parquet type | Parquet logical type |
| --- | --- | --- |
| CHAR / VARCHAR / STRING | BINARY | UTF8 |
| BOOLEAN | BOOLEAN |  |
| BINARY / VARBINARY | BINARY |  |
| GEOMETRY(crs) | BINARY | GEOMETRY(crs) |
| GEOGRAPHY(crs, algorithm) | BINARY | GEOGRAPHY(crs, algorithm) |
| DECIMAL(P, S) | P <= 9: INT32, P <= 18: INT64, P > 18: FIXED_LEN_BYTE_ARRAY | DECIMAL(P, S) |
| TINYINT | INT32 | INT_8 |
| SMALLINT | INT32 | INT_16 |
| INT | INT32 |  |
| BIGINT | INT64 |  |
| FLOAT | FLOAT |  |
| DOUBLE | DOUBLE |  |
| DATE | INT32 | DATE |
| TIME | INT32 | TIME_MILLIS |
| TIMESTAMP(P) | P <= 3: INT64, P <= 6: INT64, P > 6: INT96 | P <= 3: MILLIS, P <= 6: MICROS, P > 6: NONE |
| TIMESTAMP_LOCAL_ZONE(P) | P <= 3: INT64, P <= 6: INT64, P > 6: INT96 | P <= 3: MILLIS, P <= 6: MICROS, P > 6: NONE |
| ARRAY | 3-LEVEL LIST | LIST |
| MAP | 3-LEVEL MAP | MAP |
| MULTISET | 3-LEVEL MAP | MAP |
| ROW | GROUP |  |

Limitations:

1. [Parquet does not support nullable map keys](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#maps).
2. Parquet TIMESTAMP type with precision 9 will use INT96, but this int96 is a time zone converted value and requires additional adjustments.
3. Tables containing `GEOMETRY` or `GEOGRAPHY` columns must use Parquet for `file.format`, every entry in `file.format.per.level`, and `changelog-file.format` when configured.

## Avro

The following table lists the type mapping from Paimon type to Avro type.

| Paimon type | Avro type | Avro logical type |
| --- | --- | --- |
| CHAR / VARCHAR / STRING | string |  |
| `BOOLEAN` | `boolean` |  |
| `BINARY / VARBINARY` | `bytes` |  |
| `DECIMAL` | `bytes` | `decimal` |
| `TINYINT` | `int` |  |
| `SMALLINT` | `int` |  |
| `INT` | `int` |  |
| `BIGINT` | `long` |  |
| `FLOAT` | `float` |  |
| `DOUBLE` | `double` |  |
| `DATE` | `int` | `date` |
| `TIME` | `int` | `time-millis` |
| `TIMESTAMP` | P <= 3: long, P <= 6: long, P > 6: unsupported | P <= 3: timestampMillis, P <= 6: timestampMicros, P > 6: unsupported |
| `TIMESTAMP_LOCAL_ZONE` | P <= 3: long, P <= 6: long, P > 6: unsupported | P <= 3: localTimestampMillis, P <= 6: localTimestampMicros, P > 6: unsupported |
| `ARRAY` | `array` |  |
| `MAP` | string/char/varchar key: `map`<br> other key: `array` of key-value `record` | other key: `map` |
| `MULTISET` | string/char/varchar element: `map`<br> other element: `array` of element-count `record` | other element: `map` |
| `ROW` | `record` |  |

Note: 

In addition to the types listed above, for nullable types. Paimon maps nullable types to Avro `union(something, null)`,
where `something` is the Avro type converted from Paimon type.

You can refer to [Avro Specification](https://avro.apache.org/docs/1.12.0/specification/) for more information about Avro types.

## ORC

The following table lists the type mapping from Paimon type to Orc type.

| Paimon Type | Orc physical type | Orc logical type |
| --- | --- | --- |
| CHAR | bytes | CHAR |
| VARCHAR | bytes | VARCHAR |
| STRING | bytes | STRING |
| BOOLEAN | long | BOOLEAN |
| BYTES | bytes | BINARY |
| DECIMAL | decimal | DECIMAL |
| TINYINT | long | BYTE |
| SMALLINT | long | SHORT |
| INT | long | INT |
| BIGINT | long | LONG |
| FLOAT | double | FLOAT |
| DOUBLE | double | DOUBLE |
| DATE | long | DATE |
| TIMESTAMP | timestamp | TIMESTAMP |
| TIMESTAMP_LOCAL_ZONE | timestamp | TIMESTAMP_INSTANT |
| ARRAY | - | LIST |
| MAP | - | MAP |
| ROW | - | STRUCT |

Limitations:
1. ORC has a time zone bias when mapping `TIMESTAMP_LOCAL_ZONE` type, saving the millis value corresponding to the UTC
   literal time. Due to compatibility issues, this behavior cannot be modified.

## CSV

Experimental feature, not recommended for production.

Format Options:

| Option | Default | Type | Description |
| --- | --- | --- | --- |
| `csv.field-delimiter` | `,` | String | Field delimiter character (`','` by default), must be single character. You can use backslash to specify special characters, e.g. `'\t'` represents the tab character. |
| `csv.line-delimiter` | `\n` | String | The line delimiter for CSV format |
| `csv.quote-character` | `"` | String | Quote character for enclosing field values (`"` by default), must be single character. |
| `csv.escape-character` | `\` | String | The escape character for CSV format, must be single character. |
| `csv.include-header` | false | Boolean | Whether to include header in CSV files. |
| `csv.null-literal` | `""` | String | Null literal string that is interpreted as a null value (disabled by default). |
| `csv.skip-empty-lines` | false | Boolean | Whether to skip empty lines when reading, the same way as Spark's CSV source. Only supported for format tables. A line is empty if nothing is left after `String#trim`, which removes spaces, tabs and other characters up to U+0020. By default such a line is read as a row of NULLs. Paimon itself writes a row whose values are all NULL as an empty line in a single-column table, or as a line of delimiters only (e.g. a tab), so such rows are also skipped when this option is enabled. |
| `csv.mode` | `PERMISSIVE` | String | Allows a mode for dealing with corrupt records during reading. Currently supported values are `'PERMISSIVE'`, `'DROPMALFORMED'` and `'FAILFAST'`: <ul> <li>Option `'PERMISSIVE'` sets malformed fields to null.</li> <li>Option `'DROPMALFORMED'` ignores the whole corrupted records.</li> <li>Option `'FAILFAST'` throws an exception when it meets corrupted records.</li> </ul> |

Paimon CSV format uses [jackson databind API](https://github.com/FasterXML/jackson-databind) to parse and generate CSV string.

The following table lists the type mapping from Paimon type to CSV type.

| Paimon type | CSV type |
| --- | --- |
| `CHAR / VARCHAR / STRING` | `string` |
| `BOOLEAN` | `boolean` |
| `BINARY / VARBINARY` | `string with encoding: base64` |
| `DECIMAL` | `number` |
| `TINYINT` | `number` |
| `SMALLINT` | `number` |
| `INT` | `number` |
| `BIGINT` | `number` |
| `FLOAT` | `number` |
| `DOUBLE` | `number` |
| `DATE` | `string with format: date` |
| `TIME` | `string with format: time` |
| `TIMESTAMP` | `string with format: date-time` |
| `TIMESTAMP_LOCAL_ZONE` | `string with format: date-time` |

## Text

Experimental feature, not recommended for production.

Format Options:

| Option | Default | Type | Description |
| --- | --- | --- | --- |
| `text.line-delimiter` | `\n` | String | The line delimiter for TEXT format |

The Paimon text table contains only one field, and it is of string type.

## JSON

Experimental feature, not recommended for production.

Format Options:

| Option | Default | Type | Description |
| --- | --- | --- | --- |
| `json.ignore-parse-errors` | false | Boolean | Whether to ignore parse errors for JSON format. Skip fields and rows with parse errors instead of failing. Fields are set to null in case of errors. |
| `json.map-null-key-mode` | `FAIL` | String | How to handle map keys that are null. Currently supported values are `'FAIL'`, `'DROP'` and `'LITERAL'`: <ul> <li>Option `'FAIL'` will throw exception when encountering map with null key.</li> <li>Option `'DROP'` will drop null key entries for map.</li> <li>Option `'LITERAL'` will replace null key with string literal. The string literal is defined by `json.map-null-key-literal` option.</li> </ul> |
| `json.map-null-key-literal` | `null` | String | Literal to use for null map keys when `json.map-null-key-mode` is LITERAL. |
| `json.line-delimiter` | `\n` | String | The line delimiter for JSON format. |

Paimon JSON format uses [jackson databind API](https://github.com/FasterXML/jackson-databind) to parse and generate JSON string.

The following table lists the type mapping from Paimon type to JSON type.

| Paimon type | JSON type |
| --- | --- |
| `CHAR / VARCHAR / STRING` | `string` |
| `BOOLEAN` | `boolean` |
| `BINARY / VARBINARY` | `string with encoding: base64` |
| `DECIMAL` | `number` |
| `TINYINT` | `number` |
| `SMALLINT` | `number` |
| `INT` | `number` |
| `BIGINT` | `number` |
| `FLOAT` | `number` |
| `DOUBLE` | `number` |
| `DATE` | `string with format: date` |
| `TIME` | `string with format: time` |
| `TIMESTAMP` | `string with format: date-time` |
| `TIMESTAMP_LOCAL_ZONE` | `string with format: date-time (with UTC time zone)` |
| `ARRAY` | `array` |
| `MAP` | `object` |
| `ROW` | `object` |

## Lance

Lance is a modern columnar data format optimized for machine learning and vector search workloads. It provides high-performance read and write operations with native support for Apache Arrow.

The following table lists the type mapping from Paimon type to Lance (Arrow) type.

| Paimon Type | Lance (Arrow) type |
| --- | --- |
| CHAR / VARCHAR / STRING | UTF8 |
| BOOLEAN | BOOL |
| BINARY / VARBINARY | BINARY |
| DECIMAL(P, S) | DECIMAL128(P, S) |
| TINYINT | INT8 |
| SMALLINT | INT16 |
| INT | INT32 |
| BIGINT | INT64 |
| FLOAT | FLOAT |
| DOUBLE | DOUBLE |
| DATE | DATE32 |
| TIME | TIME32 / TIME64 |
| TIMESTAMP(P) | TIMESTAMP (unit based on precision) |
| TIMESTAMP_LOCAL_ZONE(P) | TIMESTAMP (unit based on precision, UTC time zone) |
| ARRAY | LIST |
| ROW | STRUCT |

Limitations:
1. Lance file format does not support `MAP`, `MULTISET` or `VARIANT` types.
2. Lance file format does not support `BLOB` fields stored inline in data files (`blob-descriptor-field` or `blob-view-field`). Regular `BLOB` fields are written to dedicated blob files and are not affected.

## Vortex

[Vortex](https://github.com/spiraldb/vortex) is a columnar file format that uses adaptive, data-dependent encodings to achieve high compression ratios while maintaining fast scan performance. It supports native predicate pushdown and efficient column projection.

Key features:
- **Adaptive Encoding**: Automatically selects the best encoding per column based on data distribution
- **Native Predicate Pushdown**: Comparisons, `IS [NOT] NULL`, `IN`, `NOT IN`, `BETWEEN`, and prefix, suffix and substring matches are evaluated in the scan
- **Column Projection**: Only reads requested columns from disk
- **File Statistics**: Min, max and null counts come from the native writer, so scans can skip files without the writer collecting statistics row by row
- **Vectorized Reads**: Batches are returned as columnar vectors to the engine

Local files and OSS files are read and written by a native storage client. All other file systems
are reached through the Paimon `FileIO` of the table.

Format Options:

| Option | Default | Type | Description |
|:---|:---|:---|:---|
| `vortex.worker-threads` | 4 | Integer | Minimum number of native threads that decode and encode Vortex data in the background. The pool is shared by the whole JVM and only grows. With 0 threads, only the thread that reads or writes a file drives the native work for it. |
| `vortex.compact-encodings` | false | Boolean | Java and PyPaimon writers can use compact encodings to reduce file size at the cost of read throughput. |
| `vortex.write.edition` | core2025.10.0 | String | The Vortex edition that writers use. An edition sets the encodings and layouts that a file can contain. The default is readable by Paimon 2.0 and 2.1 in Java and in PyPaimon. See the upgrade order below before you set a newer edition. |

Java writers hand at least 8192 rows to Vortex in each batch, because every batch costs a native
call and becomes a separate chunk. `write-batch-memory` still limits the memory of each batch.

Upgrade and rollback:

Each Vortex edition has a minimum Vortex version that can read it. A newer Vortex version reads the
files of all older editions, but an older version cannot read a file of an edition that it does not
know. Paimon 2.0 and 2.1 read Vortex with Vortex 0.73 in Java and with vortex-data 0.70 in PyPaimon.
With the default `vortex.write.edition`, Java and Python writers write files that Paimon 2.0 and
2.1 can read, so you can upgrade writers and readers in any order.

The default edition is old, so writers do not use the newest encodings and layouts. Newer editions
can make smaller files and faster reads. When all readers of the table use this Paimon version or a
newer one, switch to the latest edition, at this time `core2026.08.3`:
1. Upgrade all readers of the table, in all engines and in PyPaimon, to a Vortex version that reads
   the edition.
2. Then set `vortex.write.edition` to the latest edition, for example:
   `ALTER TABLE t SET ('vortex.write.edition' = 'core2026.08.3')`.

The new edition applies only to files that writers write after the change. Files written before the
change keep their edition until compaction rewrites them.

After a file is written with a newer edition, you cannot roll back the readers to an older Vortex
version that does not read it. To roll back, first rewrite or restore these files.

Limitations:
1. Vortex does not support `MAP`, `MULTISET` or `VARIANT` types.
2. Vortex does not support `BLOB` fields stored inline in data files (`blob-descriptor-field` or `blob-view-field`). Regular `BLOB` fields are written to dedicated blob files and are not affected.

## Mosaic

[Mosaic](https://paimon.apache.org/docs/mosaic/) is a columnar-bucket hybrid format optimized for wide tables. It groups columns into buckets and compresses each bucket independently with ZSTD, enabling efficient column projection that only reads the buckets containing requested columns.

Key features:
- **Column Bucketing**: Columns are grouped into configurable buckets for parallel I/O, significantly reducing read amplification on wide tables
- **Row Group Statistics**: Per-row-group min/max/null_count statistics enable row group skipping during scan
- **ZSTD Compression**: All data is compressed with ZSTD (configurable level)
- **Arrow-native**: Uses Apache Arrow as the in-memory representation for zero-copy integration

Format Options:

| Option | Default | Type | Description |
| --- | --- | --- | --- |
| `mosaic.num-buckets` | auto | Integer | Number of column buckets for parallel I/O. When set to 0 or not specified, the format auto-determines the bucket count. |
| `mosaic.stats-columns` | (empty) | String | Comma-separated column names to collect min/max statistics for filter pushdown. Empty means no statistics are collected. |
| `mosaic.read.prefetch-row-groups` | 8 | Integer | Number of row groups a reader opens ahead of the one being consumed. Opening a row group issues several dependent range reads, so prefetching overlaps that latency with decoding. Each row group ahead keeps its decoded batch in memory and uses its own input stream, see `mosaic.read.prefetch-max-bytes`. 0 disables prefetching. |
| `mosaic.read.prefetch-max-bytes` | 64 mb | MemorySize | Upper bound on the estimated decoded size of the row groups a reader keeps ahead, from their row counts and the projected column types. Wide projections or large row groups therefore lower the effective `mosaic.read.prefetch-row-groups`. |

Limitations:
1. Mosaic does not support complex types: ARRAY, MAP, MULTISET, ROW, VARIANT, BLOB, VECTOR.

For more details, see the [Mosaic documentation](https://paimon.apache.org/docs/mosaic/).

## Row

The Row format stores complete rows in independently compressed ZSTD blocks. Each decompressed
block contains a row-offset array for direct positioning. The compression level defaults to `1`
and is configured with `file.compression.zstd-level`.

- **Row positioning:** locating a row within a decompressed block is O(1); selecting and loading
  its block adds index, I/O, and decompression work.
- **Compact encoding:** a null bitmap precedes sequentially encoded field values.
- **Row selection:** the reader selects blocks and rows from requested row positions, avoiding
  decompression of unselected blocks. Vectored I/O can still read intervening bytes.

For field encodings, projection behavior, and configuration, see [Row Format](./rowformat).

## BLOB

The BLOB format is a specialized format for storing large binary objects such as images, videos, and other multimodal data. Unlike other formats that store data inline, BLOB format stores large binary data in separate files with an optimized layout for random access.

BLOB files use the `.blob` extension and have the following structure:

```
+------------------+
| Blob Entry 1     |
|   Magic Number   |  4 bytes (1481511375, Little Endian)
|   Blob Data      |  Variable length
|   Length         |  8 bytes (Little Endian)
|   CRC32          |  4 bytes (Little Endian)
+------------------+
| Blob Entry 2     |
|   ...            |
+------------------+
| Index            |  Variable (Delta-Varint compressed)
+------------------+
| Index Length     |  4 bytes (Little Endian)
| Version          |  1 byte
+------------------+
```

Each physical BLOB file stores one logical field. The field can be `BLOB`,
`ARRAY<BLOB>`, or `MAP<K, BLOB>`. For `ARRAY<BLOB>`, the variable-length data area in
an entry uses the following nested payload:

```
+----------------------+-----------------------------------------------+
| Array Magic Number   | 4 bytes (1094861634, Little Endian)           |
| Array Version        | 1 byte                                        |
| Element Count        | 4 bytes (Little Endian)                       |
| Element Data         | Concatenated bytes of all non-null elements   |
| Element Length Index | Delta-Varint compressed element lengths       |
| Index Length         | 4 bytes (Little Endian)                       |
+----------------------+-----------------------------------------------+
```

An element length of `-1` represents a null array element. An empty array is encoded
with an element count of zero and an empty element index; it is distinct from a null
array.

For `MAP<K, BLOB>`, the variable-length data area uses the following nested payload:

```
+----------------------+-----------------------------------------------+
| Map Magic Number     | 4 bytes (1296188226, Little Endian)           |
| Map Version          | 1 byte                                        |
| Entry Count          | 4 bytes (Little Endian)                       |
| Key Data             | Concatenated bytes of all non-null keys       |
| Blob Data            | Concatenated bytes of all non-null values     |
| Key Length Index     | Delta-Varint compressed key lengths           |
| Blob Length Index    | Delta-Varint compressed Blob lengths          |
| Key Index Length     | 4 bytes (Little Endian)                       |
| Blob Index Length    | 4 bytes (Little Endian)                       |
+----------------------+-----------------------------------------------+
```

The key and Blob length indexes are aligned by entry position. A length of `-1`
represents null, while zero represents an empty key or Blob. Supported key types and
their encodings are:

| Key type | Encoding |
|----------|----------|
| `TINYINT`, `SMALLINT`, `INT`, `BIGINT` | Signed integer in little-endian byte order using the type's fixed width |
| `BOOLEAN` | One byte: `0` for false and `1` for true |
| `DECIMAL(p, s)`, `p <= 18` | Eight-byte little-endian signed unscaled integer |
| `DECIMAL(p, s)`, `p > 18` | Minimal-length signed big-endian two's-complement unscaled integer |
| `DATE` | Four-byte little-endian signed count of days since 1970-01-01 |
| `TIME(p)` | Four-byte little-endian signed count of milliseconds since midnight |
| `BINARY`, `VARBINARY` (`BYTES`) | Raw bytes |
| `CHAR`, `VARCHAR` | UTF-8 bytes |

The DECIMAL scale is defined by the field type and is not stored in each key. `BINARY`
and `VARBINARY` keys are not padded, truncated, or validated against the declared length.
An empty map has an entry count of zero and is distinct from a null map. The `TIME(p)`
encoding uses Paimon's millisecond internal representation and does not add nanosecond
precision.

At the outer file index level, `-1` represents a null field and `-2` represents a
field placeholder used by data evolution.

Key features:
- **CRC32 Checksums**: Each blob entry has a CRC32 checksum for data integrity verification
- **Indexed Access**: The index at the end enables efficient random access to any blob in the file
- **Delta-Varint Compression**: The index uses delta-varint compression for space efficiency

Limitations:
1. BLOB format only supports a single `BLOB`, `ARRAY<BLOB>`, or `MAP<K, BLOB>` field per physical file.
2. BLOB format does not support predicate pushdown.
3. Statistics collection is not supported for BLOB columns.

### Video

`.video` stores complete encoded videos followed by six Delta-Varint arrays.
A span maps consecutive table rows to consecutive frames in one video.

```
+------------------------------+
| Encoded Video Payload 1..N   | Complete video bytes, concatenated
+------------------------------+
| Video Length Index           | Delta-Varint video byte lengths
| Moov Offset Index            | Delta-Varint moov offsets relative to each video payload
| Moov Length Index            | Delta-Varint moov byte lengths; 0 means no hint
| Span Row Count Index         | Delta-Varint logical row counts
| Span Video Reference Index   | Delta-Varint video ordinals; -1 NULL, -2 placeholder
| Span First Frame Index       | Delta-Varint starting presentation-order frame ordinals
+------------------------------+
| Video Length Index Size      | 4 bytes, little endian
| Moov Offset Index Size       | 4 bytes, little endian
| Moov Length Index Size       | 4 bytes, little endian
| Span Row Count Index Size    | 4 bytes, little endian
| Span Video Ref Index Size    | 4 bytes, little endian
| Span First Frame Index Size  | 4 bytes, little endian
| Magic Number                 | 4 bytes, little endian; 0x4F454449
| Version                      | 1 byte; 1
+------------------------------+
```

The footer is 29 bytes. Its six sizes are the encoded byte lengths of the arrays.
Video lengths sum to the payload region size; their prefix sums locate each video.
The three video arrays have equal entry counts. Moov ranges must fit within their
video payload; absent hints use `(0, 0)`. The three span arrays have equal entry counts. Row `r` in a span beginning at row
`s` maps to `first_frame + r - s` in the referenced video. A gap starts a new span.
One video can be referenced by multiple spans.

For example, videos of 1,000 and 2,000 bytes start at offsets 0 and 1,000.
Span arrays `[3, 2]`, `[0, 1]`, and `[10, 20]` map rows 0–2 to video 0 frames
10–12, and rows 3–4 to video 1 frames 20–21.

MP4 `moov` contains sample timing, sync flags, sizes and locations. Readers use
the stored range to fetch it and derive frame locations; no keyframe index or
metadata bytes are duplicated. Invalid hints fall back to container discovery.

A little-endian `VideoFrameDescriptor` identifies one frame:

| Field | Size | Description |
| --- | ---: | --- |
| Version | 1 byte | `1` |
| Magic | 8 bytes | `0x564944454F46524D` (`VIDEOFRM`) |
| URI length | 4 bytes | UTF-8 URI byte length |
| URI | variable | Containing file |
| Offset | 8 bytes | Video payload offset in the file |
| Length | 8 bytes | Complete video payload length |
| Frame index | 8 bytes | Zero-based presentation-order frame ordinal |
| Moov offset | 8 bytes | Relative to the video payload |
| Moov length | 8 bytes | Moov byte length; 0 means no hint |

A `.video` file serves one scalar BLOB field; references are file-local. `.blob` is unchanged.
This layout replaces the previous v1 layout; existing `.video` files must be reimported.

For usage details, configuration options, and examples, see [Blob Type](../../multimodal-table/blob).

### Audio

`.audio` v1 stores complete encoded payloads, a metadata block and a 13-byte footer.
A span maps consecutive rows to equal-sized windows in one audio stream at a fixed stride.
Fixed-width integers are little-endian.

```
+------------------------------+
| Encoded Audio Payload 1..N   | Complete encoded payloads, concatenated
+------------------------------+
| Flags                        | 4 bytes, bits 0–1 indicate optional arrays, bits 2–31 indicate extensions
| Payload Lengths              | Byte length of each payload
| Span Row Counts              | Number of logical rows in each span
| Span Payload References      | Zero-based payload index, -1 for NULL, -2 for placeholder
| Span First Samples           | Zero-based sample frame where the first window starts
| Span Sample Counts           | Number of sample frames per window
| Span Strides                 | Present if bit 0 is set. Sample frames between window starts
| Span Stream Indexes          | Present if bit 1 is set. Zero-based audio stream index
| Optional Extensions          | One length-prefixed block per set bit from 2 to 31
+------------------------------+
| Metadata Length              | 4 bytes, metadata byte count
| Metadata CRC32               | 4 bytes, checksum of all metadata including extensions
| Magic Number                 | 4 bytes, 0x4F494455
| Version                      | 1 byte, 1
+------------------------------+
```

Each array starts with its encoded byte length (unsigned varint), followed by
Delta-ZigZag-Varint values. Payload lengths sum to the data region size. Their prefix
sums locate the payloads. Each span array has one entry per span.

`Flags` applies to the entire file. For bits 0 and 1, a set bit includes the
corresponding array for all spans. A clear bit omits the array.

| Bit (mask) | Array | Writer sets the bit if any span has | Reader default when clear |
| --- | --- | --- | --- |
| 0 (`0x01`) | Span Strides | A stride different from its sample count | Each span's own sample count |
| 1 (`0x02`) | Span Stream Indexes | A nonzero audio stream index | Stream 0 for every span |

Bits 2–31 indicate optional extensions that cannot change which samples a row selects.
After the arrays, each set bit adds one block in ascending bit order. Each block starts
with a canonical unsigned varint byte length followed by that many bytes.
Readers skip unknown blocks by length and reject truncated blocks or undeclared trailing bytes.
Changes to sample selection require a new format version. Readers reject unsupported versions.

`streamIndex` counts only audio streams in the container, starting at zero.
Channel selection is independent. Each sample frame contains one value per channel.

The half-open range `[startSample, startSample + sampleCount)` counts sample frames
on the selected stream's native playback timeline. **Sample 0** is the first frame
after codec and container trimming, before any user-requested resampling.
For Ogg Opus, apply [pre-skip](https://www.rfc-editor.org/rfc/rfc7845.html#section-4.2)
and [end trimming](https://www.rfc-editor.org/rfc/rfc7845.html#section-4.4).
Use the native decoded playback rate (the stream header rate for WAV and FLAC,
48 kHz for Opus). Direct seeking and decoding from the beginning followed by
slicing must return the same first and last sample frames.

For zero-based row `i` within a span, `startSample = first_sample + i * stride`
and `sampleCount = sample_count`.
Every span must have `row_count > 0` and `first_sample >= 0`.
For spans with a nonnegative payload reference,
`sample_count` and `stride` must both be positive, even for a single row.
The last window must satisfy
`first_sample + (row_count - 1) * stride + sample_count <= 2^63 - 1`.

For example, a three-row span with `first_sample = 0`, `sample_count = 16000` and
`stride = 8000` selects `[0, 16000)`, `[8000, 24000)` and `[16000, 32000)`.
At 16 kHz, these are one-second windows with 50% overlap.

Metadata length in bytes and row count must each fit in a signed 32-bit integer.

A little-endian `AudioFrameDescriptor` identifies one decoded sample range:

| Field | Size | Description |
| --- | ---: | --- |
| Version | 1 byte | `1` |
| Magic | 8 bytes | `0x415544494F46524D` (`AUDIOFRM`) |
| URI length | 4 bytes | UTF-8 URI byte length |
| URI | variable | Containing file |
| Offset | 8 bytes | Complete encoded payload offset |
| Length | 8 bytes | Complete encoded payload byte length |
| Start sample | 8 bytes | Zero-based decoded sample position |
| Sample count | 8 bytes | Positive decoded sample frame count |
| Stream index | 8 bytes | Zero-based audio stream index, limited to `Integer.MAX_VALUE` |

A `.audio` file serves one scalar BLOB field. Payloads are copied without decoding or
re-encoding; the decoder seeks within them without an additional codec seek-point index.
Ordinary `.blob` storage is unchanged. See [Audio Sample Storage](../../multimodal-table/audio).
