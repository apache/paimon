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

from pypaimon.execution.python.index.data_evolution_index_source_meta import DataEvolutionIndexSourceMeta
from pypaimon.globalindex.global_index_meta import CENTROID_INDEX_MAGIC


def is_centroid_router(meta):
    return meta.index_meta is not None and meta.index_meta.startswith(CENTROID_INDEX_MAGIC + b"\x01R")


def has_centroid_scalar_fields(meta):
    return bool(meta.extra_field_ids) and meta.is_centroid_index()


_HEADER = Struct('>8sBciqq')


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


def centroid_routers(entries, retained):
    groups = defaultdict(list)
    for entry in entries:
        if entry.kind == 0:
            key = _group_key(entry)
            if key is not None:
                groups[key].append(entry)
    routers = []
    definitions = {}
    for key, group in groups.items():
        router, roles = _validate_group(group)
        routers.append(router)
        _check_scalar_fields(key, definitions, roles)
    if definitions:
        # Only the router and Full Text entries are needed to resolve the retained fields.
        types = defaultdict(set)
        retained_routers = {}
        for entry in retained:
            key = _group_key(entry)
            if key is None or key[:4] not in definitions:
                continue
            meta = entry.index_file.global_index_meta
            if is_centroid_router(meta):
                retained_routers[key] = meta
            elif meta.index_meta[9:10] == b'T':
                types[key].add(_HEADER.unpack_from(meta.index_meta)[3])
        for key, meta in retained_routers.items():
            _check_scalar_fields(key, definitions, _scalar_roles(meta, types.get(key, ())))
    return routers


def _scalar_roles(meta, full_text):
    return {field: b'T' if field in full_text else b'B' for field in meta.extra_field_ids or []}


def _check_scalar_fields(key, definitions, roles):
    # An append inherits one router's fields, but visibility requires every field in the partition.
    previous = definitions.setdefault(key[:4], roles)
    if previous != roles:
        raise RuntimeError("Conflicting centroid scalar fields %s and %s on vector field %s. "
                           "Retry the operation against the latest snapshot." % (previous, roles, key[3]))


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
        if (version != 1 or role not in (b'R', b'S', b'B', b'T')
                or number < 0 or file.file_size < 0 or file.row_count < 0):
            raise invalid
        if role == b'R':
            if offset != 0 or size != 0:
                raise invalid
            routers.append((entry, number))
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
    router, nlist = routers[0]
    file = router.index_file
    meta = file.global_index_meta
    metric = meta.index_meta[_HEADER.size:]
    extra = meta.extra_field_ids or []
    extra_ids = set(extra)
    range_length = meta.row_range_end - meta.row_range_start + 1
    if (file.row_count != 0 or (file.file_size == 0) != (nlist == 0)
            or metric not in (b'l2', b'inner_product', b'cosine')
            or meta.index_field_id in extra_ids or len(extra_ids) != len(extra)
            or meta.row_range_start < 0 or range_length <= 0 or (batches and nlist == 0)
            or not DataEvolutionIndexSourceMeta.is_data_evolution_meta(meta.source_meta)):
        raise invalid
    if extra and not batches:
        raise RuntimeError("Centroid scalar fields require at least one non-null vector in each row-ID range.")
    router_source = DataEvolutionIndexSourceMeta.deserialize(meta.source_meta)
    first_batch = next(iter(batches.values()))[1] if batches else {}
    roles = {field: role for field, (_, role) in first_batch.items()}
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
        if (scalar_indexes.keys() != extra_ids or any(
                index.row_count != vector_count or role != roles[field]
                for field, (index, role) in scalar_indexes.items())):
            raise invalid
        scalar_schemas = {
            DataEvolutionIndexSourceMeta.deserialize(index.global_index_meta.source_meta).source_schema_id
            for index, _ in scalar_indexes.values()
        }
        if len(scalar_schemas) > 1 or any(schema is None or schema < 0 for schema in scalar_schemas):
            raise invalid
    return router, roles
