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

"""As-of, interpolation and window matching within a sorted group."""

import json
import math
from bisect import bisect_left, bisect_right

import pyarrow as pa

import pyarrow.compute as pc

from pypaimon.catalog.table_query_auth import TableQueryAuthResult
from pypaimon.common.predicate_json_parser import _collect_all_field_refs_from_transform
from pypaimon.common.transform_schema import effective_masked_schema as _effective_masked_schema
from pypaimon.read.query_auth_split import QueryAuthSplit, resolve_auth_result
from pypaimon.schema.data_types import PyarrowFieldParser
from pypaimon.multimodal.temporal import (
    _ROW_ID, _aggregate_output_type, _arrow_rows, _checked_plan, _linear_output_type,
    _python_scalar, _table_schema)


_TIME_KEY = object()


def time_keys(values, time_type):
    from pypaimon.multimodal.temporal import _time_search_keys
    return _time_search_keys(values, time_type).to_numpy(zero_copy_only=False)


def payload_reader():
    """Share decoded groups across all payload reads in a temporal join."""
    from pypaimon.execution.python.read.reader.format_pyarrow_reader import _DecodedRowGroupCache
    from pypaimon.read.read_type import OutputProjection
    from pypaimon.read.table_read import TableRead
    cache = _DecodedRowGroupCache(64 * 1024 * 1024)

    def new_read(builder):
        paths = builder._output_name_paths()
        if paths is None:
            read = builder.new_read()
        else:
            # Python Data Evolution readers need the whole ROW. Extract the
            # requested leaves with the regular output projection after masking.
            columns = [(field.name, path) for field, path in zip(builder._output_fields(), paths)]
            roots = list(dict.fromkeys(path[0] for path in paths))
            fields = builder.table.new_read_builder().with_projection(roots).read_type()
            read = TableRead(builder.table, builder._predicate, fields,
                             output_projection=OutputProjection(columns, named=True))
        read._parquet_row_group_cache = cache
        return read

    return new_read


def metadata_read(query, plan_builder, key_columns, output_columns):
    table = plan_builder.table
    splits, masking = _plan_with_internal_row_id(
        plan_builder,
        query._temporal_snapshot_id,
        getattr(query, "_temporal_empty", False),
    )
    key_masking = {
        name: masking[name] for name in key_columns if name in masking
    }
    dependencies = _mask_dependencies(
        key_masking, key_columns, _table_schema(query))
    if masking:
        splits = _with_active_masking(splits, key_columns)
    read_projection = list(dict.fromkeys(
        output_columns + dependencies))
    read_builder = table.new_read_builder().with_projection(read_projection)
    if query._predicate is not None:
        read_builder = read_builder.with_filter(query._predicate)
    if query._limit is not None:
        read_builder = read_builder.with_limit(query._limit)

    physical_schema = PyarrowFieldParser.from_paimon_schema(
        read_builder.read_type())
    effective_schema = _effective_masked_schema(
        physical_schema, key_masking)
    for name in key_columns:
        physical_type = physical_schema.field(name).type
        effective_type = effective_schema.field(name).type
        if effective_type != physical_type:
            raise TypeError(
                "Temporal key %r must preserve its type after column "
                "masking; got %s instead of %s."
                % (name, effective_type, physical_type)
            )
    return read_builder, splits


def payload_read(query, plan_builder, read_projection, new_read, schema, visible_paths):
    table = plan_builder.table
    splits, masking = _plan_with_internal_row_id(
        plan_builder,
        query._temporal_snapshot_id,
        getattr(query, "_temporal_empty", False),
    )

    projected_builder = table.new_read_builder().with_projection(
        list(dict.fromkeys(read_projection + [_ROW_ID])))
    projected_schema = PyarrowFieldParser.from_paimon_schema(
        projected_builder._output_fields())
    projected_paths = projected_builder._output_name_paths()
    if projected_paths is not None:
        table_names = set(_table_schema(query).names)
        for field, path in zip(projected_schema, projected_paths):
            if (field.name in masking and field.name != path[0]
                    and field.name not in table_names):
                raise ValueError(
                    "Temporal alignment cannot safely apply column "
                    "masking to nested projection %r."
                    % ".".join(path)
                )
    if projected_paths is None:
        active_targets = projected_schema.names
    else:
        active_targets = list(dict.fromkeys(
            path[0] for path in projected_paths))
    dependencies = _mask_dependencies(
        masking, active_targets, _table_schema(query))
    read_projection = list(dict.fromkeys(
        read_projection + dependencies + [_ROW_ID]))
    builder = table.new_read_builder().with_projection(read_projection)
    row_id_name = _ROW_ID
    paths = builder._output_name_paths()
    if paths is not None:
        row_id_name = next(
            field.name for field, path in zip(builder._output_fields(), paths) if path == [_ROW_ID]
        )
    if query._predicate is not None:
        builder = builder.with_filter(query._predicate)
    read = new_read(builder)
    physical_schema = PyarrowFieldParser.from_paimon_schema(
        read.read_type)
    effective_schema = _effective_masked_schema(
        physical_schema, masking)
    schema = _project_effective_schema(
        schema, visible_paths, effective_schema, masking)
    return read, splits, schema, row_id_name


def _plan_with_internal_row_id(
        builder, expected_snapshot_id, empty=False):
    scan = builder.new_scan()
    if empty:
        auth_result = resolve_auth_result(
            getattr(scan, "_query_auth_fn", None), scan._read_type)
        masking = _masking_rules([auth_result])
        if _ROW_ID in masking:
            raise ValueError(
                "Temporal alignment cannot use a query that masks _ROW_ID.")
        return [], masking

    auth_results = []
    query_auth = getattr(scan, "_query_auth_fn", None)
    if query_auth is not None:
        def capture_auth(select):
            result = query_auth(select)
            auth_results.append(result)
            return result

        scan._query_auth_fn = capture_auth
    plan = _checked_plan(scan, expected_snapshot_id)
    splits = plan._row_id_input(builder.table)
    auth_results.extend(
        split.auth_result for split in splits
        if isinstance(split, QueryAuthSplit)
    )
    masking = _masking_rules(auth_results)
    if _ROW_ID in masking:
        raise ValueError(
            "Temporal alignment cannot use a query that masks _ROW_ID.")
    return splits, masking


def _masking_rules(auth_results):
    masking = None
    for auth_result in auth_results:
        if auth_result is None:
            continue
        current = dict(
            getattr(auth_result, "column_masking", None) or {})
        if masking is None:
            masking = current
        elif current != masking:
            raise RuntimeError(
                "Column masking rules changed during query planning.")
    parsed = {}
    for name, rule in (masking or {}).items():
        if not rule:
            continue
        transform = json.loads(rule)
        if transform is not None:
            parsed[name] = transform
    return parsed


def _with_active_masking(splits, targets):
    active = set(targets)
    result = []
    for split in splits:
        if not isinstance(split, QueryAuthSplit):
            result.append(split)
            continue
        auth = split.auth_result
        masking = getattr(auth, "column_masking", None) or {}
        restricted = {
            name: rule for name, rule in masking.items() if name in active
        }
        if restricted == masking:
            result.append(split)
            continue
        auth = TableQueryAuthResult(
            filter=getattr(auth, "filter", None),
            column_masking=restricted or None,
        )
        result.append(
            QueryAuthSplit(split.split, auth)
            if auth.has_restrictions else split.split
        )
    return result


def _mask_dependencies(masking, targets, table_schema):
    dependencies = set()
    ordered_targets = list(dict.fromkeys(targets))
    readable = set(ordered_targets)
    pending = list(ordered_targets)
    while pending:
        target = pending.pop(0)
        transform = masking.get(target)
        if transform is None:
            continue
        for name in _collect_all_field_refs_from_transform(transform):
            if name not in table_schema.names:
                raise ValueError(
                    "Column masking for %r refers to unknown field %r."
                    % (target, name)
                )
            if name not in readable:
                readable.add(name)
                dependencies.add(name)
                pending.append(name)
    return [
        name for name in table_schema.names if name in dependencies
    ]


def _project_effective_schema(
        schema, name_paths, effective_schema, masking):
    if not masking:
        return schema
    paths = name_paths or [(field.name,) for field in schema]
    fields = []
    for field, path in zip(schema, paths):
        target = path[0]
        if not masking.get(target):
            fields.append(field)
            continue
        masked_field = effective_schema.field(target)
        masked_type = masked_field.type
        for name in path[1:]:
            if not pa.types.is_struct(masked_type):
                raise TypeError(
                    "Column masking for %r no longer produces the struct "
                    "required by nested projection %r."
                    % (target, ".".join(path))
                )
            index = masked_type.get_field_index(name)
            if index < 0:
                raise TypeError(
                    "Column masking for %r does not produce nested field %r."
                    % (target, name)
                )
            masked_type = masked_type[index].type
        fields.append(pa.field(
            field.name, masked_type, nullable=True,
            metadata=field.metadata))
    return pa.schema(fields, metadata=schema.metadata)


def metadata_rows(table, on, time_type):
    rows = _arrow_rows(table)
    if pa.types.is_timestamp(time_type):
        times = table[on].combine_chunks()
        for index, row in enumerate(rows):
            row[_TIME_KEY] = times[index].value
    else:
        for row in rows:
            row[_TIME_KEY] = row[on]
    return rows


def match_asof(source, anchor_row):
    key = tuple(anchor_row[name] for name in source.by)
    bounds = source._index.get(key)
    if bounds is None:
        return None
    target_key = anchor_row[_TIME_KEY]
    index = _match_index(
        source._time_keys, target_key, source.direction, *bounds,
        allow_exact_matches=source.allow_exact_matches)
    if index is None:
        return None
    matched_key = _python_scalar(source._time_keys[index])
    if (source._tolerance_key is not None
            and abs(matched_key - target_key) > source._tolerance_key):
        return None
    return source._row_ids[index].as_py()


def _match_index(times, target, method, start=0, end=None, *,
                 allow_exact_matches=True):
    end = len(times) if end is None else end
    if start >= end:
        return None
    position = bisect_left(times, target, start, end)
    if method == "backward":
        if allow_exact_matches:
            position = bisect_right(times, target, start, end)
        return position - 1 if position > start else None
    if method == "forward":
        if not allow_exact_matches:
            position = bisect_right(times, target, position, end)
        return position if position < end else None
    if method == "nearest":
        if (allow_exact_matches
                and position < end and times[position] == target):
            return bisect_right(times, target, position, end) - 1
        before = position - 1
        if not allow_exact_matches:
            position = bisect_right(times, target, position, end)
        if before < start:
            return position if position < end else None
        if position == end:
            return before
        before_value = _python_scalar(times[before])
        after_value = _python_scalar(times[position])
        if target - before_value <= after_value - target:
            return before
        return position
    raise ValueError("Unknown temporal match method %r." % method)


def match_interpolation(source, anchor_row):
    key = tuple(anchor_row[name] for name in source.by)
    bounds = source._index.get(key)
    if bounds is None:
        return None
    start, end = bounds
    target = anchor_row[_TIME_KEY]
    position = bisect_left(source._time_keys, target, start, end)
    if position < end and source._time_keys[position] == target:
        exact = bisect_right(
            source._time_keys, target, position, end) - 1
        row_id = source._row_ids[exact].as_py()
        return row_id, row_id, 0.0, 0, 1
    if position == start or position == end:
        return None

    before = position - 1
    after = position
    before_time = _python_scalar(source._time_keys[before])
    after_time = _python_scalar(source._time_keys[after])
    if (source._tolerance_key is not None
            and max(target - before_time, after_time - target)
            > source._tolerance_key):
        return None
    return (
        source._row_ids[before].as_py(),
        source._row_ids[after].as_py(),
        *_linear_weight(target, before_time, after_time, source.time_type),
    )


def match_window(source, anchor_row):
    key = tuple(anchor_row[name] for name in source.by)
    bounds = source._index.get(key)
    if bounds is None:
        return 0, 0
    target = anchor_row[_TIME_KEY]
    start, end = bounds
    left = target - source._preceding_key
    right = target + source._following_key
    if (pa.types.is_integer(source.time_type)
            or pa.types.is_timestamp(source.time_type)):
        first_key = (
            math.ceil(left)
            if source.closed in ("both", "left")
            else math.floor(left) + 1
        )
        last_key = (
            math.floor(right)
            if source.closed in ("both", "right")
            else math.ceil(right) - 1
        )
        # Avoid comparing NumPy keys with out-of-range Python integers.
        first_key = max(first_key, _python_scalar(source._time_keys[start]))
        last_key = min(last_key, _python_scalar(source._time_keys[end - 1]))
        if first_key > last_key:
            return 0, 0
        first = bisect_left(
            source._time_keys, first_key, start, end)
        last = bisect_right(
            source._time_keys, last_key, first, end)
    else:
        first = (
            bisect_left(source._time_keys, left, start, end)
            if source.closed in ("both", "left")
            else bisect_right(source._time_keys, left, start, end)
        )
        last = (
            bisect_right(source._time_keys, right, first, end)
            if source.closed in ("both", "right")
            else bisect_left(source._time_keys, right, first, end)
        )
    return first, last


def anchor_keys(metadata, on, by, time_type):
    return metadata_rows(metadata, on, time_type)


def build_index(source, metadata):
    index = {}
    group_columns = [metadata[name].combine_chunks() for name in source.by]
    encode = getattr(pc, "run_end_encode", None)
    if len(group_columns) == 1 and encode is not None:
        column = group_columns[0]
        data_type = column.type
        # Only use types whose Arrow runs have Python key equality.
        # In particular, run-end encoding distinguishes -0.0 from +0.0.
        if (pa.types.is_integer(data_type)
                or pa.types.is_boolean(data_type)
                or pa.types.is_string(data_type)
                or pa.types.is_large_string(data_type)
                or pa.types.is_binary(data_type)
                or pa.types.is_large_binary(data_type)):
            try:
                groups = encode(column, run_end_type=pa.int64())
            except pa.ArrowNotImplementedError:
                pass
            else:
                start = 0
                # Avoid Arrow scalar conversion per run for dense groups.
                ends = groups.run_ends.to_numpy().tolist()
                for key, end in zip(groups.values.to_pylist(), ends):
                    index[(key,)] = (start, end)
                    start = end
                return index
    previous = None
    start = 0
    for position in range(len(metadata)):
        key = tuple(column[position].as_py() for column in group_columns)
        if position and key != previous:
            index[previous] = (start, position)
            start = position
        previous = key
    if len(metadata):
        index[previous] = (start, len(metadata))
    return index


def asof(source, anchor_rows, fetcher):
    matches = [match_asof(source, row) for row in anchor_rows]
    matched_ids = [match for match in matches if match is not None]
    unique_ids = list(dict.fromkeys(matched_ids))
    values = fetcher.fetch(unique_ids)
    positions = {
        row_id: index for index, row_id in enumerate(unique_ids)
    }
    take = pa.array([
        None if match is None else positions[match]
        for match in matches
    ], type=pa.int64())
    arrays = []
    for field in source.payload_schema:
        array = pc.take(values[field.name], take)
        array.validate()
        arrays.append(array)
    return arrays


def interpolate(source, anchor_rows, fetcher):
    matches = [match_interpolation(source, row) for row in anchor_rows]
    matched_ids = []
    for match in matches:
        if match is not None:
            matched_ids.extend(match[:2])
    unique_ids = list(dict.fromkeys(matched_ids))
    values = fetcher.fetch(unique_ids)
    positions = {
        row_id: index for index, row_id in enumerate(unique_ids)
    }
    before = pa.array([
        None if match is None else positions[match[0]]
        for match in matches
    ], type=pa.int64())
    after = pa.array([
        None if match is None else positions[match[1]]
        for match in matches
    ], type=pa.int64())
    weights = pa.array([
        None if match is None else match[2]
        for match in matches
    ], type=pa.float64())
    ratios = [
        None if match is None else match[3:5]
        for match in matches
    ]

    arrays = []
    for field in source.payload_schema:
        array = _interpolate_array(
            pc.take(values[field.name], before),
            pc.take(values[field.name], after),
            weights,
            ratios,
        )
        array.validate()
        arrays.append(array)
    return arrays


def window(source, anchor_rows, fetcher):
    ranges = [match_window(source, row) for row in anchor_rows]
    slices = [(0, 0)] * len(ranges)
    unique_ids = []
    covered_end = 0
    offset = 0
    # Ranges refer to sorted metadata positions, not contiguous row IDs.
    # Fetch their union in that order so each window becomes an Arrow slice.
    for index, (start, end) in sorted(
            enumerate(ranges), key=lambda item: item[1]):
        if start == end:
            continue
        if start >= covered_end:
            offset = len(unique_ids) - start
        unread_start = max(start, covered_end)
        if end > unread_start:
            unique_ids.extend(
                source._row_ids.slice(unread_start, end - unread_start).to_pylist())
            covered_end = end
        slices[index] = (start + offset, end - start)
    values = fetcher.fetch(unique_ids)
    aggregations_by_source = {}
    for index, (source_name, aggregation) in enumerate(source.aggregations.values()):
        aggregations_by_source.setdefault(source_name, []).append(
            (index, aggregation))

    arrays = [None] * len(source.aggregations)
    for source_name, aggregations in aggregations_by_source.items():
        effective = fetcher.schema.field(source_name)
        output_types = [
            _aggregate_output_type(effective.type, aggregation)
            for _, aggregation in aggregations
        ]
        source_values = values[source_name]
        results = [[] for _ in aggregations]
        for start, length in slices:
            selected = source_values.slice(start, length)
            for (_, aggregation), result in zip(aggregations, results):
                result.append(_aggregate_values(selected, aggregation))
            del selected
        for (index, _), result, output_type in zip(
                aggregations, results, output_types):
            arrays[index] = pa.array(result, type=output_type)
    return arrays


def _aggregate_values(selected, aggregation):
    if len(selected) == 0:
        return 0 if aggregation == "count" else None
    if aggregation == "count":
        return pc.count(selected).as_py()
    if aggregation == "mean":
        items = [item for item in selected.to_pylist()
                 if item is not None]
        if not items:
            return None
        if pa.types.is_integer(selected.type):
            return sum(items) / len(items)
        if not all(math.isfinite(item) for item in items):
            return pc.mean(selected).as_py()
        try:
            return math.fsum(items) / len(items)
        except OverflowError:
            pass
        scale = max(abs(item) for item in items)
        if scale == 0:
            return 0.0
        return (math.fsum(item / scale for item in items) / len(items)) * scale
    if aggregation == "min":
        return pc.min(selected).as_py()
    if aggregation == "max":
        return pc.max(selected).as_py()
    chunks = selected.chunks if isinstance(selected, pa.ChunkedArray) else (selected,)
    if aggregation == "last":
        chunks = reversed(chunks)
    for chunk in chunks:
        if chunk.null_count == len(chunk):
            continue
        indices = range(len(chunk))
        if aggregation == "last":
            indices = reversed(indices)
        for index in indices:
            scalar = chunk[index]
            if scalar.is_valid:
                value = scalar.as_py()
                # A valid dictionary index can still reference a null value.
                if value is not None:
                    return value
    return None


def _linear_weight(target, before, after, data_type):
    if pa.types.is_integer(data_type) or pa.types.is_timestamp(data_type):
        numerator = target - before
        denominator = after - before
        return numerator / denominator, numerator, denominator
    if pa.types.is_floating(data_type):
        ratios = [float(value).as_integer_ratio()
                  for value in (target, before, after)]
        common_denominator = max(
            denominator for unused, denominator in ratios)
        target, before, after = [
            numerator * (common_denominator // denominator)
            for numerator, denominator in ratios
        ]
        numerator = target - before
        denominator = after - before
        weight = numerator / denominator
        return weight, numerator, denominator
    weight = float(target - before) / (after - before)
    numerator, denominator = weight.as_integer_ratio()
    return weight, numerator, denominator


def _interpolate_array(before, after, weights, ratios):
    if isinstance(before, pa.ChunkedArray):
        before = before.combine_chunks()
    if isinstance(after, pa.ChunkedArray):
        after = after.combine_chunks()
    data_type = before.type
    output_type = _linear_output_type(data_type)
    if pa.types.is_fixed_size_list(data_type):
        size = data_type.list_size
        repeated = pa.array([
            weight for weight in weights.to_pylist() for unused in range(size)
        ], type=pa.float64())
        repeated_ratios = [
            ratio for ratio in ratios for unused in range(size)
        ]
        values = _interpolate_array(
            before.values.slice(before.offset * size, len(before) * size),
            after.values.slice(after.offset * size, len(after) * size),
            repeated,
            repeated_ratios,
        )
        mask = pc.or_(before.is_null(), after.is_null())
        result = pa.FixedSizeListArray.from_arrays(values, size)
        return pc.if_else(mask, pa.scalar(None, type=result.type), result)

    if pa.types.is_integer(data_type):
        result = []
        for start, end, ratio in zip(
                before.to_pylist(), after.to_pylist(), ratios):
            if start is None or end is None or ratio is None:
                result.append(None)
                continue
            numerator, denominator = ratio
            result.append((
                start * (denominator - numerator) + end * numerator
            ) / denominator)
        return pa.array(result, type=pa.float64())

    start = pc.cast(before, pa.float64())
    end = pc.cast(after, pa.float64())
    result = pc.add(
        pc.multiply(start, pc.subtract(1.0, weights)),
        pc.multiply(end, weights),
    )
    result = pc.if_else(pc.equal(start, end), start, result)
    result = pc.if_else(pc.equal(weights, 0.0), start, result)
    if result.type != output_type:
        result = pc.cast(result, output_type)
    return result
