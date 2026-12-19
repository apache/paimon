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

"""Validate the centroid index groups written to a Python index manifest."""

from collections import defaultdict
from struct import Struct

from pypaimon.index.data_evolution_index_source_meta import DataEvolutionIndexSourceMeta


_HEADER = Struct('>8sBciqq')
_INT = Struct('>i')
_ROLES = {1: (b'R', b'S', b'B'), 2: (b'R', b'T')}


def _group_key(entry):
    file = entry.index_file
    meta = file.global_index_meta
    if meta is None or not meta.is_centroid_index():
        return None
    return (tuple(entry.partition.values), entry.bucket, file.index_type,
            meta.index_field_id, meta.row_range_start, meta.row_range_end)


def check_centroid_deletes(survivors, deletes):
    deleted_groups = {_group_key(entry) for entry in deletes}
    deleted_groups.discard(None)
    if deleted_groups:
        for entry in survivors:
            if entry.kind == 0 and _group_key(entry) in deleted_groups:
                raise RuntimeError("Cannot partially delete centroid generation for '%s'"
                                   % entry.index_file.file_name)


def centroid_routers(entries):
    groups = defaultdict(list)
    for entry in entries:
        if entry.kind == 0:
            key = _group_key(entry)
            if key is not None:
                groups[key].append(entry)
    return [_validate_group(group) for group in groups.values()]


def _validate_group(entries):
    invalid = RuntimeError("Incomplete or conflicting centroid generation for '%s'" % entries[0].index_file.file_name)
    routers = []
    batches = {}
    for entry in entries:
        file = entry.index_file
        descriptor = file.global_index_meta.index_meta
        if len(descriptor) < _HEADER.size:
            raise invalid
        _, version, role, number, offset, size = _HEADER.unpack_from(descriptor)
        if role not in _ROLES.get(version, ()) or number < 0 or file.file_size < 0 or file.row_count < 0:
            raise invalid
        if role == b'R':
            if offset != 0 or size != 0:
                raise invalid
            routers.append((entry, number, version))
        else:
            if offset < 0 or size <= 0 or file.file_size == 0 or file.row_count == 0:
                raise invalid
            shards, scalar_indexes = batches.setdefault((offset, size), ({}, {}))
            parts = shards if role == b'S' else scalar_indexes
            if number in parts:
                raise invalid
            parts[number] = (file, role)
    if len(routers) != 1:
        raise invalid
    router, nlist, version = routers[0]
    file = router.index_file
    meta = file.global_index_meta
    metric = meta.index_meta[_HEADER.size:]
    extra = meta.extra_field_ids or []
    full_text_fields = set()
    if version == 2:
        if len(metric) < _INT.size:
            raise invalid
        count = _INT.unpack_from(metric)[0]
        extent = _INT.size * (count + 1)
        if count <= 0 or extent > len(metric):
            raise invalid
        full_text_fields = {field for (field,) in _INT.iter_unpack(metric[_INT.size:extent])}
        if len(full_text_fields) != count or not full_text_fields.issubset(extra):
            raise invalid
        metric = metric[extent:]
    range_length = meta.row_range_end - meta.row_range_start + 1
    if (file.row_count != 0 or (file.file_size == 0) != (nlist == 0)
            or metric not in (b'l2', b'inner_product', b'cosine')
            or meta.index_field_id in extra or len(set(extra)) != len(extra)
            or meta.row_range_start < 0 or range_length <= 0 or bool(batches) != (nlist > 0)
            or not DataEvolutionIndexSourceMeta.is_data_evolution_meta(meta.source_meta)):
        raise invalid
    router_source = DataEvolutionIndexSourceMeta.deserialize(meta.source_meta)
    for entry in entries:
        part = entry.index_file.global_index_meta
        if (part.extra_field_ids != meta.extra_field_ids
                or not DataEvolutionIndexSourceMeta.is_data_evolution_meta(part.source_meta)):
            raise invalid
        part_source = DataEvolutionIndexSourceMeta.deserialize(part.source_meta)
        if part_source.scan_snapshot_id < router_source.scan_snapshot_id:
            raise invalid
    previous_end = 0
    for (offset, size), (shards, scalar_indexes) in sorted(batches.items()):
        vector_count = sum(shard.row_count for shard, _ in shards.values())
        if (offset < previous_end or offset + size > range_length
                or not 0 < vector_count <= size or any(shard_id >= nlist for shard_id in shards)):
            raise invalid
        previous_end = offset + size
        for shard, _ in shards.values():
            payload = shard.global_index_meta.index_meta[_HEADER.size:]
            if metric == b'l2' and file.index_type in ('ivf-flat', 'ivf-pq'):
                if len(payload) != 4 or int.from_bytes(payload, 'big', signed=True) <= 0:
                    raise invalid
            elif payload:
                raise invalid
        expected = {field: (vector_count, b'T' if field in full_text_fields else b'B') for field in extra}
        if {field: (index.row_count, role) for field, (index, role) in scalar_indexes.items()} != expected:
            raise invalid
        scalar_schemas = {
            DataEvolutionIndexSourceMeta.deserialize(index.global_index_meta.source_meta).source_schema_id
            for index, _ in scalar_indexes.values()
        }
        if len(scalar_schemas) > 1 or any(schema is None or schema < 0 for schema in scalar_schemas):
            raise invalid
    return router
