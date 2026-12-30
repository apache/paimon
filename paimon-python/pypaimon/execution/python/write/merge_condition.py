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

import re
import sys
from typing import Set

import pyarrow as pa


_COL_REF_PATTERN = re.compile(r'\b([st])\.(\w+)\b')


def _load_datafusion():
    if sys.version_info[:2] < (3, 10):
        raise ImportError(
            "merge_into condition expressions require Python 3.10 or newer"
        )
    try:
        import datafusion
        return datafusion
    except ImportError:
        raise ImportError(
            "merge_into condition expressions require DataFusion. "
            "Install it with: pip install 'pypaimon[datafusion]'"
        )


# Ignore comments and literal text when binding names. A quoted flat column
# already has the spelling DataFusion needs.
_STRING_LITERAL = re.compile(r"""'(?:[^']|'')*'|--[^\n]*|/\*.*?\*/""", re.DOTALL)
_SQL_TOKEN = re.compile(_STRING_LITERAL.pattern + r'|"(?:[^"]|"")*"', re.DOTALL)


def _strip_string_literals(condition: str) -> str:
    return _STRING_LITERAL.sub(' ', condition)


def has_subquery(condition: str) -> bool:
    return bool(re.search(r'\bselect\b', _SQL_TOKEN.sub(' ', condition), re.I))


def rewrite_condition(condition: str) -> str:
    if has_subquery(condition):
        return _SQL_TOKEN.sub(lambda m: ' ' if m.group().startswith(('--', '/*')) else m.group(), condition)
    parts, last = [], 0
    for m in _SQL_TOKEN.finditer(condition):
        parts.append(_COL_REF_PATTERN.sub(r'"\1.\2"', condition[last:m.start()]))
        parts.append(" " if m.group().startswith(("--", "/*")) else m.group())
        last = m.end()
    parts.append(_COL_REF_PATTERN.sub(r'"\1.\2"', condition[last:]))
    return ''.join(parts)


def extract_columns(condition: str) -> Set[str]:
    stripped = _strip_string_literals(condition)
    return {f"{m.group(1)}.{m.group(2)}"
            for m in _COL_REF_PATTERN.finditer(stripped)}


def _filter_subquery(ctx, batch: pa.Table, condition: str) -> pa.Table:
    # Real relation aliases let DataFusion resolve local names and correlated
    # references. A local "s.id" is distinct from an outer s.id. Join only
    # by the position in this batch and recover input order after filtering.
    import pyarrow.compute as pc

    position = '__merge_position'
    while any(name.split('.', 1)[-1] == position for name in batch.column_names):
        position += '_'
    indices = pa.array(range(batch.num_rows), type=pa.int64())
    rows = batch.append_column(position, indices)
    ctx.register_record_batches('_batch', [[part] for part in rows.to_batches()])
    query = f'SELECT _batch.{position} FROM _batch'
    for alias in ('s', 't'):
        columns = []
        for name in batch.column_names:
            if name.startswith(alias + '.'):
                field = name[2:].replace('"', '""')
                columns.append(f'"{alias}.{field}" AS "{field}"')
        if columns:
            projection = ', '.join(columns)
            query += f' JOIN (SELECT {position}, {projection} FROM _batch) {alias} USING ({position})'
    selected = ctx.sql(f'{query} WHERE {condition}').to_arrow_table().column(0)
    return batch.filter(pc.is_in(indices, value_set=selected))


def filter_batch(
    batch: pa.Table, condition: str, _pre_rewritten: bool = False,
) -> pa.Table:
    if batch.num_rows == 0:
        return batch
    datafusion = _load_datafusion()
    rewritten = condition if _pre_rewritten else rewrite_condition(condition)
    config = datafusion.SessionConfig().set(
        "datafusion.optimizer.enable_round_robin_repartition", "false"
    )
    ctx = datafusion.SessionContext(config)
    if has_subquery(rewritten):
        return _filter_subquery(ctx, batch, rewritten)
    input_batches = batch.to_batches()
    # Use one batch per partition and rebuild from partitioned batches so
    # DataFusion neither concatenates 32-bit offsets nor reorders the input.
    ctx.register_record_batches(
        "_batch", [[record_batch] for record_batch in input_batches]
    )
    result = ctx.sql(
        f'SELECT * FROM _batch WHERE {rewritten}'
    )
    output_batches = [
        record_batch
        for partition in result.collect_partitioned()
        for record_batch in partition
    ]
    if not output_batches:
        return batch.schema.empty_table()
    return pa.Table.from_batches(output_batches)


def partition_batch(batch, condition):
    """Evaluate WHEN once, keeping NULL and false rows for later clauses."""
    if condition is None:
        return batch, batch.slice(0, 0)
    import pyarrow.compute as pc

    position = "__merge_ordinal"
    while position in batch.column_names:
        position += "_"
    indices = pa.array(range(batch.num_rows), type=pa.int64())
    selected = filter_batch(batch.append_column(position, indices), condition, _pre_rewritten=True)
    if not selected.num_rows:
        return batch.slice(0, 0), batch
    if selected.num_rows == batch.num_rows:
        return batch, batch.slice(0, 0)
    remaining = pc.invert(pc.is_in(indices, value_set=selected.column(position)))
    return selected.drop_columns([position]), batch.filter(remaining)


def apply_condition(
    batch: pa.Table, rewritten: str, empty_schema: pa.Schema,
) -> pa.Table:
    batch = filter_batch(batch, rewritten, _pre_rewritten=True)
    if batch.num_rows == 0:
        return empty_schema.empty_table()
    return batch
