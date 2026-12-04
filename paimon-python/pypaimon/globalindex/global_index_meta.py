# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Global index metadata."""

from dataclasses import dataclass
from typing import List, Optional


CENTROID_INDEX_MAGIC = b"PAIMCENT"


@dataclass
class GlobalIndexMeta:
    """Schema for global index metadata."""

    row_range_start: int
    row_range_end: int
    index_field_id: int
    extra_field_ids: Optional[List[int]] = None
    index_meta: Optional[bytes] = None
    source_meta: Optional[bytes] = None

    def has_centroid_bitmap_fields(self) -> bool:
        return bool(self.extra_field_ids) and self.is_centroid_index()

    def is_centroid_index(self) -> bool:
        return _is_centroid_index(self.index_meta)

    def is_centroid_router(self) -> bool:
        return self.index_meta is not None and self.index_meta.startswith(CENTROID_INDEX_MAGIC + b"\x01R")

    def centroid_row_id_offset(self) -> int:
        if self.index_meta is None or not self.index_meta.startswith(CENTROID_INDEX_MAGIC + b"\x01S"):
            return 0
        # A shard has a 14-byte header, then 0 or 4 native bytes and an optional 8-byte offset.
        size = len(self.index_meta) - 14
        if size not in (0, 4, 8, 12):
            raise ValueError("Invalid centroid shard payload length")
        offset = int.from_bytes(self.index_meta[-8:], 'big', signed=True) if size >= 8 else 0
        if not 0 <= offset <= self.row_range_start:
            raise ValueError("Invalid centroid shard row ID offset")
        return offset

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, GlobalIndexMeta):
            return False
        return (
            self.row_range_start == other.row_range_start and
            self.row_range_end == other.row_range_end and
            self.index_field_id == other.index_field_id and
            self.extra_field_ids == other.extra_field_ids and
            self.index_meta == other.index_meta and
            self.source_meta == other.source_meta
        )

    def __hash__(self) -> int:
        extra_ids_tuple = tuple(self.extra_field_ids) if self.extra_field_ids else None
        return hash((
            self.row_range_start,
            self.row_range_end,
            self.index_field_id,
            extra_ids_tuple,
            self.index_meta,
            self.source_meta,
        ))


@dataclass
class GlobalIndexIOMeta:
    """I/O metadata for global index files."""

    file_name: str
    file_size: int
    metadata: Optional[bytes] = None
    # Optional full path, mirrors Java IndexFileMeta.externalPath(). When set,
    # readers should open this path directly instead of joining the caller's
    # index_path with file_name (Java FileStorePathFactory#toPath prefers
    # externalPath over indexPath/fileName).
    external_path: Optional[str] = None

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, GlobalIndexIOMeta):
            return False
        return (
            self.file_name == other.file_name and
            self.file_size == other.file_size and
            self.metadata == other.metadata and
            self.external_path == other.external_path
        )

    def __hash__(self) -> int:
        return hash((self.file_name, self.file_size, self.external_path))


def _is_centroid_index(metadata: Optional[bytes]) -> bool:
    # Paimon Core prefixes routed manifest metadata with this layout marker.
    return metadata is not None and metadata.startswith(CENTROID_INDEX_MAGIC)


def range_vector_index_file(io_metas: List[GlobalIndexIOMeta]) -> GlobalIndexIOMeta:
    if any(_is_centroid_index(meta.metadata) for meta in io_metas):
        raise NotImplementedError("Centroid-sharded vector indexes require table-level search with pypaimon-rust.")
    assert len(io_metas) == 1, "Expected exactly one index file per shard"
    return io_metas[0]
