################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

"""Blob I/O helpers for the Daft integration."""

from __future__ import annotations

from functools import lru_cache
from typing import BinaryIO, Dict


@lru_cache(maxsize=16)
def _get_table(catalog_key: tuple, table: str):
    from pypaimon.catalog.catalog_factory import CatalogFactory
    catalog_options = dict(catalog_key)
    return CatalogFactory.create(catalog_options).get_table(table)


def _cache_key(catalog_options: Dict[str, str]) -> tuple:
    return tuple(sorted(catalog_options.items()))


def _file_range_fields():
    from pypaimon.daft.daft_compat import file_range_position_field, file_range_size_field
    return file_range_position_field(), file_range_size_field()


def _range_attr(file, name):
    # Prefer _inner accessors: they read the embedded range; public File.size
    # does a network stat (~200ms/blob).
    inner = getattr(file, "_inner", None)
    src = inner if inner is not None and hasattr(inner, name) else file
    v = getattr(src, name)
    return v() if callable(v) else v


def _resolve_file_range(file, pos_field=None, size_field=None):
    if pos_field is None:
        pos_field, size_field = _file_range_fields()
    return (_range_attr(file, "path"),
            _range_attr(file, pos_field),
            _range_attr(file, size_field))


def open_blob(file, catalog_options: Dict[str, str], table: str) -> BinaryIO:
    """Open a Daft ``File`` as a seekable stream via pypaimon's FileIO."""
    from pypaimon.table.row.blob import BlobDescriptor
    path, offset, length = _resolve_file_range(file)
    source = _get_table(_cache_key(catalog_options), table)
    return source.file_io._open_blob(BlobDescriptor(path, offset, length), source.table_path)


def read_blob(column, catalog_options: Dict[str, str], table: str, *, max_concurrency: int = 64):
    """Read a blob ``File`` column to ``binary`` bytes via concurrent ranged reads."""
    import daft
    from daft import DataType

    @daft.func.batch(return_dtype=DataType.binary())
    def _read_blobs(files):
        import pyarrow as pa

        pos_field, size_field = _file_range_fields()
        file_io = _get_table(_cache_key(catalog_options), table).file_io
        try:
            struct = files.to_arrow()
            struct = getattr(struct, "storage", struct)
            paths, offsets, lengths = (struct.field(name) for name in ("url", pos_field, size_field))
        except (AttributeError, KeyError, TypeError, ValueError):
            # Older Daft layouts expose file ranges only through Python objects.
            ranges = [None if f is None else _resolve_file_range(f, pos_field, size_field)
                      for f in files.to_pylist()]
            return pa.array(file_io.read_ranges_coalesced_views(ranges, max_concurrency), type=pa.binary())

        import pyarrow.compute as pc
        mask = struct.is_null()
        for array in (paths, offsets, lengths):
            if array.null_count:
                mask = pc.or_(mask, array.is_null())
        ranges = pa.StructArray.from_arrays(
            [paths.cast(pa.string()).dictionary_encode(), offsets.cast(pa.int64()), lengths.cast(pa.int64())],
            names=["file", "offset", "length"], mask=mask)
        return file_io._read_arrow_ranges(ranges, max_concurrency)

    return _read_blobs(column)
