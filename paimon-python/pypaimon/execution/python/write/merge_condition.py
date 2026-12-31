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

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc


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


def _condition_mask(batch: pa.Table, rewritten: str) -> pa.Array:
    datafusion = _load_datafusion()
    ctx = datafusion.SessionContext()
    # Use a position name absent from both the input and the condition so a
    # misspelled reference cannot accidentally match the bookkeeping column.
    position = '__merge_position'
    names = {name.split('.', 1)[-1] for name in batch.column_names}
    condition = rewritten.lower()
    while position in names or position in condition:
        position += '_'
    rows = batch.append_column(position, pa.array(np.arange(batch.num_rows, dtype=np.int64)))
    ctx.register_record_batches('_batch', [[part] for part in rows.to_batches()])
    query = f'SELECT _batch.{position} FROM _batch'
    if has_subquery(rewritten):
        # Relation aliases distinguish correlated references from names
        # declared inside a subquery.
        for alias in ('s', 't'):
            columns = []
            for name in batch.column_names:
                if name.startswith(alias + '.'):
                    field = name[2:].replace('"', '""')
                    columns.append(f'"{alias}.{field}" AS "{field}"')
            if columns:
                projection = ', '.join(columns)
                query += f' JOIN (SELECT {position}, {projection} FROM _batch) {alias} USING ({position})'

    # Let WHERE enforce predicate semantics. Only positions cross back from
    # DataFusion, so payload offsets and input order survive repartitioning.
    selected = ctx.sql(f'{query} WHERE {rewritten}').to_arrow_table().column(0)
    mask = np.zeros(batch.num_rows, dtype=bool)
    mask[selected.to_numpy()] = True
    return pa.array(mask)


def filter_batch(
    batch: pa.Table, condition: str, _pre_rewritten: bool = False,
) -> pa.Table:
    if batch.num_rows == 0:
        return batch
    rewritten = condition if _pre_rewritten else rewrite_condition(condition)
    return batch.filter(_condition_mask(batch, rewritten))


def partition_batch(batch, condition):
    """Evaluate WHEN once, keeping NULL and false rows for later clauses."""
    if condition is None or batch.num_rows == 0:
        return batch, batch.slice(0, 0)
    mask = _condition_mask(batch, condition)
    if not pc.any(mask).as_py():
        return batch.slice(0, 0), batch
    if pc.all(mask).as_py():
        return batch, batch.slice(0, 0)
    return batch.filter(mask), batch.filter(pc.invert(mask))


def apply_condition(
    batch: pa.Table, rewritten: str, empty_schema: pa.Schema,
) -> pa.Table:
    batch = filter_batch(batch, rewritten, _pre_rewritten=True)
    if batch.num_rows == 0:
        return empty_schema.empty_table()
    return batch
