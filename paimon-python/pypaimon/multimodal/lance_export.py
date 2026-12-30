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

"""Streaming, materialized exports of multimodal scans to Lance datasets."""

import os
from copy import copy

import pyarrow as pa

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.predicate_json_parser import _collect_all_field_refs_from_transform, parse_column_masking
from pypaimon.multimodal.blob_read import contains_header, fetch_blob_bodies
from pypaimon.read.push_down_utils import predicate_field_names, rewrite_predicate_indices
from pypaimon.read.read_support import close_read_source
from pypaimon.schema.data_types import (
    ArrayType,
    AtomicType,
    MapType,
    MultisetType,
    RowType,
    VectorType,
    is_array_blob_type,
    is_blob_file_type,
    is_blob_type,
    is_map_blob_type,
)
from pypaimon.table.row.blob import VideoFrameDescriptor


def export_lance(query, uri, *, mode, blob_mode, storage_options, blob_parallelism):
    if mode not in ("create", "overwrite"):
        raise ValueError("export_lance mode must be 'create' or 'overwrite'.")
    if blob_mode != "materialize":
        raise ValueError("export_lance blob_mode must be 'materialize'.")
    if not isinstance(blob_parallelism, int) or isinstance(blob_parallelism, bool) or blob_parallelism < 1:
        raise ValueError("blob_parallelism must be a positive integer.")
    uri = os.fspath(uri)
    if not uri:
        raise ValueError("export_lance requires a non-empty destination URI.")
    try:
        import lance
    except ImportError as error:
        raise ImportError("export_lance requires Lance; install 'pypaimon[lance]'.") from error
    # Resolve once, including an empty table. All schema, planning and BLOB
    # reads must use the same view even if another writer commits meanwhile.
    query = copy(query)
    table = query._table
    query._table = table.pin_read_view()
    if query._table.fields != table.fields:
        # Predicates were bound before the read schema was refreshed.
        query._predicate = rewrite_predicate_indices(
            query._predicate, query._table.new_read_builder()._table_read_fields())
    # Materialize ordinary BLOBs in the scan only when the filter cannot observe
    # the change from descriptors to payloads. Filter-only columns count too.
    options = query._table.options
    blobs = set(query._readable_blob_columns())
    if (blobs and options.blob_as_descriptor() and not options.query_auth_enabled
            and not options.blob_descriptor_fields() and not options.blob_view_fields()
            and (query._predicate is None or blobs.isdisjoint(predicate_field_names(query._predicate)))):
        query._table = query._table.copy({CoreOptions.BLOB_AS_DESCRIPTOR.key(): "false"})
    builder = query._configured_read_builder()
    fields = builder._output_fields()
    names = [field.name for field in fields]
    if not names or len(names) != len(set(names)):
        raise ValueError("export_lance requires at least one column and unique output column names.")
    video_fields = query._table.options.video_frame_fields()
    # A nested projection's alias may match an unrelated source column.
    video_field_ids = {field.id for field in query._table.fields if field.name in video_fields}
    for field in fields:
        if "." in field.name:
            raise ValueError(
                "export_lance does not support '.' in top-level column %r; project it out." % field.name)
        if field.id in video_field_ids:
            raise ValueError("export_lance does not support video-frame column %r; project it out." % field.name)
        if _contains_type(field.type, "VARIANT"):
            raise ValueError("export_lance does not support VARIANT column %r; project it out." % field.name)
        if _contains_type(field.type, "BLOB") and not is_blob_file_type(field.type):
            raise ValueError(
                "export_lance only supports BLOB, ARRAY<BLOB> and MAP<K, BLOB> output columns; "
                "project nested BLOB column %r separately." % field.name)

    map_blobs = [field.name for field in fields if is_map_blob_type(field.type)]
    array_blobs = [field.name for field in fields if is_array_blob_type(field.type)]
    read_payloads = not query._table.options.blob_as_descriptor()
    plan = builder.new_scan().plan()
    blob_columns, descriptor_columns, unresolved_views = [], [], []
    if any(is_blob_file_type(field.type) for field in fields):
        policies = plan._policy_splits(query._table)
        blob_columns, descriptor_columns, unresolved_views = _blob_reference_columns(
            query._table, fields, policies, read_payloads)
    read = builder.new_read()
    if read_payloads and descriptor_columns:
        # Python can also resolve legacy video descriptors in ordinary BLOB fields.
        # Check before materialization, without changing the predicate or mask inputs.
        def validate_descriptors(name, values):
            if name in descriptor_columns:
                _check_descriptor_column(name, values)

        read._validate_blob_descriptors = validate_descriptors
    reader = read._to_managed_arrow_batch_reader(
        plan, blob_parallelism=blob_parallelism if read_payloads else None)
    batches = None
    failure = None
    try:
        export_fields = []
        for field in fields:
            output_field = reader.schema.field(field.name)
            output_field = output_field.with_type(_lance_arrow_type(output_field.type))
            # Native storage is limited to scalar output fields. Container
            # values retain their ordinary nested Arrow binary layout.
            if is_blob_type(field.type):
                output_field = output_field.with_metadata({
                    **(output_field.metadata or {}), b"lance-encoding:blob": b"true",
                })
            export_fields.append(output_field)
        schema = pa.schema(export_fields, metadata=reader.schema.metadata)
        batches = _export_batches(reader, names, schema, query._table, blob_columns,
                                  map_blobs, array_blobs, descriptor_columns, unresolved_views, blob_parallelism)
        # Use the validated format for native Blobs and nullable structures.
        return lance.write_dataset(
            batches, uri, schema=schema, mode=mode,
            storage_options=storage_options, data_storage_version="2.1")
    except BaseException as error:
        failure = error
        raise
    finally:
        try:
            close_read_source(batches, failure)
        finally:
            close_read_source(reader, failure)


def _check_descriptor_column(name, values):
    if contains_header(values, VideoFrameDescriptor):
        raise ValueError("export_lance does not support video-frame column %r; project it out." % name)


def _blob_reference_columns(table, fields, splits, materialized):
    by_name = {field.name: field for field in table.new_read_builder()._table_read_fields()}
    by_id = {field.id: field for field in table.fields}
    descriptor_fields = table.options.blob_descriptor_fields()
    video_fields = table.options.video_frame_fields()
    unresolved_views = (table.options.blob_view_fields()
                        if (not table.options.get(CoreOptions.BLOB_VIEW_RESOLVE_ENABLED)
                            or table.catalog_context() is None) else set())
    # Plans normally share one captured policy. Compare provenance if a
    # planner returns multiple policies rather than guessing from masked bytes.
    policies = {id(getattr(split, "auth_result", None)): getattr(split, "auth_result", None) for split in splits}
    result = None
    for policy in list(policies.values()) or [None]:
        masks = parse_column_masking(policy.column_masking) if policy is not None else {}
        blobs, descriptors, views = [], [], []
        for field in fields:
            if not is_blob_file_type(field.type):
                continue
            source = by_id[field.id]
            transform = masks.get(source.name)
            if transform is not None:
                if transform["name"] != "FIELD_REF":
                    inputs = _collect_all_field_refs_from_transform(transform)
                    if video_fields.intersection(inputs):
                        raise ValueError("export_lance does not support masks with video-frame inputs.")
                    if unresolved_views.intersection(inputs):
                        raise ValueError("export_lance does not support masks with unresolved blob-view inputs.")
                    if not materialized and any(
                            is_blob_file_type(by_name[name].type)
                            for name in inputs):
                        raise ValueError("export_lance only supports direct FIELD_REF masks with BLOB inputs.")
                    continue
                source = by_name[transform["fieldRef"]["name"]]
                if not is_blob_file_type(source.type):
                    continue
            if source.name in video_fields:
                raise ValueError("export_lance does not support video-frame column %r; project it out." % source.name)
            blobs.append(field.name)
            if source.name in descriptor_fields:
                # Before resolution the reader sees physical names, after projection it sees aliases.
                descriptors.append(source.name if materialized else field.name)
            if source.name in unresolved_views:
                views.append(field.name)
        current = ([] if materialized else blobs, descriptors, views)
        if result is not None and result != current:
            raise ValueError("export_lance requires consistent BLOB masking provenance across splits.")
        result = current
    return result


def _export_batches(reader, names, schema, read_table, blob_columns, map_blobs,
                    array_blobs, descriptor_columns, unresolved_views, parallelism):
    for batch in reader:
        batch = batch.select(names)
        for column in unresolved_views:
            if batch.column(column).null_count != batch.num_rows:
                raise ValueError("export_lance does not support unresolved blob-view column %r." % column)
        bodies = {}
        if blob_columns:
            for column in descriptor_columns:
                _check_descriptor_column(column, batch.column(column))
            bodies = fetch_blob_bodies(
                read_table.file_io, batch, blob_columns, parallelism, map_blobs, array_blobs,
                descriptor_cols=descriptor_columns)
        arrays = []
        for index, field in enumerate(schema):
            if field.name in bodies:
                array = pa.array(bodies[field.name], type=field.type)
            else:
                array = batch.column(index)
                if array.type != field.type:
                    array = array.view(field.type)
            arrays.append(array)
        yield pa.RecordBatch.from_arrays(arrays, schema=schema)


def _lance_arrow_type(data_type):
    # Lance does not accept Arrow MAP. Its entries can be represented without
    # losing ordering, NULLs or duplicate keys as a list of key/value structs.
    if pa.types.is_map(data_type):
        return pa.list_(pa.struct([
            data_type.key_field.with_type(_lance_arrow_type(data_type.key_type)),
            data_type.item_field.with_name("value").with_type(_lance_arrow_type(data_type.item_type)),
        ]))
    if pa.types.is_struct(data_type):
        return pa.struct([field.with_type(_lance_arrow_type(field.type)) for field in data_type])
    if (pa.types.is_list(data_type) or pa.types.is_large_list(data_type)
            or pa.types.is_fixed_size_list(data_type)):
        child = data_type.value_field.with_type(_lance_arrow_type(data_type.value_type))
        if pa.types.is_large_list(data_type):
            return pa.large_list(child)
        if pa.types.is_fixed_size_list(data_type):
            return pa.list_(child, data_type.list_size)
        return pa.list_(child)
    return data_type


def _contains_type(data_type, name):
    if isinstance(data_type, AtomicType):
        return data_type.type.upper() == name
    if isinstance(data_type, RowType):
        return any(_contains_type(field.type, name) for field in data_type.fields)
    if isinstance(data_type, MapType):
        return _contains_type(data_type.key, name) or _contains_type(data_type.value, name)
    if isinstance(data_type, (ArrayType, MultisetType, VectorType)):
        return _contains_type(data_type.element, name)
    return False
