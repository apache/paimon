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

"""Shared execution rules for global index builds and drops."""

from collections.abc import Mapping

from pypaimon.common.options.core_options import CoreOptions, StartupMode
from pypaimon.common.predicate import Predicate
from pypaimon.globalindex.index_types import VINDEX_IDENTIFIERS
from pypaimon.snapshot.time_travel_util import INCREMENTAL_SCAN_KEYS, SCAN_KEYS


def build_options(table, index_type, options, extra_fields):
    options = dict(options or {})
    if index_type in VINDEX_IDENTIFIERS:
        options = _vector_procedure_options(table, options)
    if extra_fields is not None:
        if options.get("extra_fields") is not None:
            raise ValueError("Specify extra_fields only once.")
        options["extra_fields"] = (
            dict(extra_fields) if isinstance(extra_fields, Mapping) else extra_fields)
    return options


def _vector_procedure_options(table, options):
    # A caller can echo the effective table options. Unchanged values keep
    # their precedence as schema options, as in the Rust vector builder.
    table_values = table.options.to_map()
    keys = {key for key, value in table_values.items()
            if value is not None and not key.startswith(('scan.', 'incremental-'))
            and (key not in options or options[key] is not None)}
    if keys and keys <= options.keys():
        return {key: value for key, value in options.items()
                if value is None or value != table_values.get(key)}
    return options


def build_index(request, execution, concurrency, ray_remote_args, *, execute):
    if execution not in ("local", "ray"):
        raise ValueError("execution must be 'local' or 'ray'.")
    if execution == "local" and (concurrency is not None or ray_remote_args is not None):
        raise ValueError("Ray options require execution='ray'.")
    if execution == "ray":
        from pypaimon.ray.global_index_build import validate_build_options
        concurrency, ray_remote_args = validate_build_options(concurrency, ray_remote_args)
    empty, selection = _index_selection(request)
    if empty:
        return 0 if execute else []
    return request._table._write.build_global_index(
        request, selection, execute=execute, execution=execution,
        concurrency=concurrency, ray_remote_args=ray_remote_args)


def drop_index(request, *, execute=False, dry_run=False):
    empty, selection = _index_selection(request)
    if empty:
        return 0 if execute else []
    return request._table._write.build_global_index_drop(request, selection, execute=execute, dry_run=dry_run)


def _index_selection(request):
    """Validate the branch head and distinguish an empty selection from an unrestricted scan."""
    table = request._table
    options = table.options.to_map()
    mode = table.options.get(CoreOptions.SCAN_MODE)
    if (table.is_snapshot_pinned()
            or any(options.get(key) is not None for key in SCAN_KEYS + INCREMENTAL_SCAN_KEYS)
            or mode not in (StartupMode.DEFAULT, StartupMode.LATEST, StartupMode.LATEST_FULL, StartupMode.FULL)):
        raise ValueError("Global index changes require a full view of the branch head.")

    selection = _partition_filter(table, request._partition_filter, request._partitions)
    if selection is not None:
        constant = selection.constant_value()
        if constant is not None:
            return not constant, None
    return False, selection


def _partition_filter(table, predicate, partitions):
    if predicate is None and partitions is None:
        return None

    from pypaimon.common.predicate_utils import partition_selector, unwrap_encoded_scalar

    if predicate is not None:
        if not isinstance(predicate, Predicate):
            raise ValueError("partition_filter requires a Predicate. Pass partition specs via partitions.")
        return partition_selector(table, predicate)

    import pyarrow as pa
    from pypaimon.common.predicate_builder import PredicateBuilder

    if isinstance(partitions, dict):
        partitions = [partitions]

    predicate_builder = PredicateBuilder(table.partition_keys_fields)
    partition_predicates = []
    for partition in partitions:
        if not isinstance(partition, dict):
            raise ValueError("Each index partition spec must be a dictionary.")
        if not partition:
            raise ValueError("An index partition spec cannot be empty.")
        sub_predicates = []
        for key, value in partition.items():
            if key not in table.partition_keys:
                raise ValueError(
                    "Partition spec key '%s' is not a partition column. "
                    "Partition keys are: %s"
                    % (key, list(table.partition_keys))
                )
            value = unwrap_encoded_scalar(value)
            if value is None or (isinstance(value, pa.Scalar) and not value.is_valid):
                sub_predicates.append(predicate_builder.is_null(key))
            else:
                sub_predicates.append(predicate_builder.equal(key, value))
        partition_predicates.append(predicate_builder.and_predicates(sub_predicates))
    if not partition_predicates:
        return predicate_builder.always_false()
    return partition_selector(table, predicate_builder.or_predicates(partition_predicates))
