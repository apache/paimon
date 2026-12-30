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

"""Arrow sources and callback inputs shared by the MERGE executors."""

from typing import Any, Sequence

import pyarrow as pa


def _normalize_memory_source(source: Any) -> pa.Table:
    if isinstance(source, pa.Table):
        return source
    try:
        import pandas as pd
    except ImportError:
        pd = None
    if pd is not None and isinstance(source, pd.DataFrame):
        return pa.Table.from_pandas(source, preserve_index=False)
    raise TypeError(
        "source must be a pyarrow.Table, a pandas.DataFrame, or a "
        "Paimon table; got {}.".format(type(source).__name__)
    )


def build_update_schema(
    target_pa_schema: pa.Schema,
    update_cols: Sequence[str],
    row_id_name: str,
) -> pa.Schema:
    return pa.schema(
        [pa.field(row_id_name, pa.int64(), nullable=False)]
        + [target_pa_schema.field(col) for col in update_cols]
    )


def build_delete_schema(row_id_name: str) -> pa.Schema:
    return pa.schema([pa.field(row_id_name, pa.int64(), nullable=False)])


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
