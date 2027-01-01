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

"""Evaluate normalized MERGE assignments on the Arrow rows selected by Python."""

from typing import Any, Dict, Optional, Sequence, Tuple

import pyarrow as pa

from pypaimon.utils.arrow_utils import cast_arrow
from pypaimon.table.data_evolution_merge_into import LiteralValue, SourceColumnRef, TargetColumnRef


def restore_join_keys(batch: pa.Table, on_pairs):
    # Arrow joins coalesce ON keys; callbacks still expose both SQL aliases.
    for source, target in on_pairs:
        source_name, target_name = "s." + source, "t." + target
        if target_name in batch.column_names:
            if source_name in batch.column_names:
                batch = batch.set_column(batch.schema.get_field_index(source_name),
                                         source_name, batch.column(target_name))
            else:
                batch = batch.append_column(source_name, batch.column(target_name))
    return batch


def _merge_callable_input(batch: pa.Table, on_pairs):
    batch = restore_join_keys(batch, on_pairs)
    return batch.select(sorted(name for name in batch.column_names
                               if name.startswith(("t.", "s."))))


def vectorized_matched_transform(
    batch: pa.Table,
    spec: Dict[str, Any],
    on_pairs: Sequence[Tuple[str, str]],
    update_cols: Sequence[str],
    row_id_name: str,
    update_schema: pa.Schema,
    callable_input: Optional[pa.Table] = None,
) -> pa.Table:
    arrays = [batch.column(f"t.{row_id_name}")]
    arrays.extend(_assignment_arrays(batch, spec, update_cols, update_schema, matched=True,
                                     on_pairs=on_pairs, callable_input=callable_input))
    return pa.Table.from_arrays(arrays, schema=update_schema)


def vectorized_insert_transform(
    batch: pa.Table,
    spec: Dict[str, Any],
    target_field_names: Sequence[str],
    target_pa_schema: pa.Schema,
) -> pa.Table:
    arrays = _assignment_arrays(batch, spec, target_field_names, target_pa_schema, matched=False)
    return pa.Table.from_arrays(arrays, schema=target_pa_schema)


def _assignment_arrays(batch, spec, columns, schema, *, matched, on_pairs=(), callable_input=None):
    available = set(batch.schema.names)
    arrays = []
    for name in columns:
        out_type = schema.field(name).type
        if name not in spec:
            arrays.append(batch.column(f"t.{name}") if matched else pa.nulls(batch.num_rows, type=out_type))
            continue
        value = spec[name]
        if callable_input is None and callable(value) and not isinstance(value, type):
            callable_input = _merge_callable_input(batch, on_pairs)
        arrays.append(_resolve_spec_array(value, batch, available, on_pairs, out_type, callable_input))
    return arrays


def cast_to_schema(batch: pa.Table, schema: pa.Schema) -> pa.Table:
    return batch if batch.schema == schema else cast_arrow(batch, schema)


def _resolve_spec_array(
    val: Any,
    batch: pa.Table,
    available: set,
    on_pairs: Sequence[Tuple[str, str]],
    out_type: pa.DataType,
    callable_input: Optional[pa.Table] = None,
):
    if callable(val) and not isinstance(val, type):
        # Public MERGE callbacks see the joined t./s. columns. The internal
        # predicate-update adapter supplies its existing unqualified read view.
        result = val(_merge_callable_input(batch, on_pairs) if callable_input is None else callable_input)
        if not isinstance(result, (pa.Array, pa.ChunkedArray)):
            raise ValueError(
                "Callable SET values must return a pyarrow.Array or "
                "pyarrow.ChunkedArray."
            )
        if len(result) != batch.num_rows:
            raise ValueError(
                "Callable SET result length must match matched row count: "
                f"{len(result)} != {batch.num_rows}."
            )
        if result.type != out_type:
            result = cast_arrow(result, out_type)
        return result
    if isinstance(val, LiteralValue):
        return pa.array([val.value] * batch.num_rows, type=out_type)
    if isinstance(val, SourceColumnRef):
        ref = val.column
        if f"s.{ref}" in available:
            return batch.column(f"s.{ref}")
        for sk, tk in on_pairs:
            if sk == ref and f"t.{tk}" in available:
                return batch.column(f"t.{tk}")
        return pa.nulls(batch.num_rows, type=out_type)
    if isinstance(val, TargetColumnRef):
        col_name = f"t.{val.column}"
        return batch.column(col_name) if col_name in available else pa.nulls(
            batch.num_rows, type=out_type
        )
    raise TypeError(f"unexpected spec value type: {type(val).__name__}")
