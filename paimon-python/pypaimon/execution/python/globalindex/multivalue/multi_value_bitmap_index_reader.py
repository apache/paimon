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

"""Bitmap-backed multivalue global index reader for ARRAY and ARRAY<ROW> columns."""

import datetime
from decimal import Decimal
import struct
from concurrent.futures import Executor, Future
from typing import Dict, FrozenSet, List, Optional, Set

from pypaimon.common.predicate import ARRAY_METHODS, ArrayLiterals, Predicate
from pypaimon.execution.python.globalindex.bitmap.lazy_filtered_bitmap_reader import (
    LazyFilteredBitmapReader,
)
from pypaimon.execution.python.globalindex.key_serializer import (
    BinarySerializer,
    KeySerializer,
    _parse_decimal_params,
    _parse_precision,
    _timestamp_to_millis_nanos,
    create_serializer,
)
from pypaimon.execution.python.globalindex.multivalue.multi_value_index_file_meta import (
    MultiValueIndexFileMeta,
)
from pypaimon.globalindex.global_index_meta import GlobalIndexIOMeta
from pypaimon.globalindex.global_index_reader import FieldRef, GlobalIndexReader, _completed_future
from pypaimon.globalindex.global_index_result import GlobalIndexResult
from pypaimon.schema.data_types import AtomicType, DataField, DataType, RowType


def field_key(field_id: int, key_bytes: bytes) -> bytes:
    """Encode an ARRAY<ROW> multivalue composite key: big-endian int32 field_id + key bytes."""
    return struct.pack('>i', field_id) + key_bytes


def _encode_exact_key(
    data_type: DataType,
    serializer: KeySerializer,
    literal: object,
    allow_submicro_ts: bool = True,
) -> Optional[bytes]:
    """Serialize ``literal`` only if encoding preserves exact value semantics."""
    if not isinstance(data_type, AtomicType):
        return None
    type_name = data_type.type.upper()
    try:
        if type_name.startswith(('DECIMAL', 'NUMERIC')):
            precision, scale = _parse_decimal_params(type_name)
            dec = literal if isinstance(literal, Decimal) else Decimal(str(literal))
            if not dec.is_finite():
                return None
            encoded = serializer.serialize(dec)
            decoded = serializer.deserialize(encoded)
            if decoded != dec:
                return None
            # Reject values whose unscaled representation exceeds declared precision.
            unscaled_digits = len(str(abs(int(decoded.scaleb(scale)))))
            if unscaled_digits > precision:
                return None
            return encoded

        if type_name in ('TINYINT', 'SMALLINT', 'INT', 'INTEGER', 'BIGINT'):
            if isinstance(literal, bool):
                return None
            encoded = serializer.serialize(literal)
            decoded = serializer.deserialize(encoded)
            if decoded != literal:
                return None
            return encoded

        if type_name.startswith('TIME') and not type_name.startswith('TIMESTAMP'):
            if isinstance(literal, datetime.time) and literal.microsecond % 1000 != 0:
                return None
            encoded = serializer.serialize(literal)
            decoded = serializer.deserialize(encoded)
            if isinstance(literal, datetime.time) and decoded != literal:
                return None
            return encoded

        if type_name.startswith('TIMESTAMP'):
            precision = _parse_precision(type_name, 6)
            is_ltz = type_name.startswith('TIMESTAMP_LTZ') or 'WITH LOCAL TIME ZONE' in type_name
            millis, nano_of_ms = _timestamp_to_millis_nanos(literal, precision, is_ltz)
            if precision < 9:
                unit_ns = 10 ** (9 - precision)
                if (millis * 1_000_000 + nano_of_ms) % unit_ns != 0:
                    return None
            if not allow_submicro_ts and nano_of_ms % 1000 != 0:
                return None
            return serializer.serialize(literal)

        return serializer.serialize(literal)
    except (ArithmeticError, OverflowError, ValueError, TypeError, struct.error):
        return None


class MultiValueBitmapIndexReader(GlobalIndexReader):
    """Exposes array-element membership lookup over the bitmap global index format."""

    def __init__(
        self,
        file_io,
        index_path: str,
        io_metas: List[GlobalIndexIOMeta],
        element_type: DataType,
        executor: Executor,
        fallback_scan_max_size: int,
    ):
        self._element_type = element_type
        self._is_row_array = isinstance(element_type, RowType)
        self._child_fields_by_id: Dict[int, DataField] = {}
        self._indexed_children: FrozenSet[int] = frozenset()
        self._key_serializer: Optional[KeySerializer] = None

        if self._is_row_array:
            row_type = element_type
            self._child_fields_by_id = {f.id: f for f in row_type.fields}
            children: Optional[Set[int]] = None
            unwrapped: List[GlobalIndexIOMeta] = []
            for io_meta in io_metas:
                meta = MultiValueIndexFileMeta.deserialize(io_meta.metadata)
                current = set(meta.indexed_child_field_ids)
                if children is None:
                    children = current
                else:
                    children.intersection_update(current)
                unwrapped.append(
                    GlobalIndexIOMeta(
                        file_name=io_meta.file_name,
                        file_size=io_meta.file_size,
                        metadata=meta.bounds,
                        external_path=io_meta.external_path,
                        row_count=io_meta.row_count,
                    )
                )
            self._indexed_children = frozenset(children or ())
            self._bitmap_reader = LazyFilteredBitmapReader(
                key_serializer=BinarySerializer(),
                file_io=file_io,
                index_path=index_path,
                io_metas=unwrapped,
                executor=executor,
                fallback_scan_max_size=fallback_scan_max_size,
            )
        else:
            self._key_serializer = create_serializer(element_type)
            self._bitmap_reader = LazyFilteredBitmapReader(
                key_serializer=self._key_serializer,
                file_io=file_io,
                index_path=index_path,
                io_metas=io_metas,
                executor=executor,
                fallback_scan_max_size=fallback_scan_max_size,
            )

    @property
    def indexed_children(self) -> FrozenSet[int]:
        return self._indexed_children

    def visit_array_contains(
        self, field_ref: FieldRef, literal: object
    ) -> 'Future[Optional[GlobalIndexResult]]':
        if self._is_row_array or self._key_serializer is None:
            return _completed_future(None)
        if literal is None:
            return _completed_future(GlobalIndexResult.create_empty())
        if _encode_exact_key(
            self._element_type, self._key_serializer, literal, allow_submicro_ts=False
        ) is None:
            return _completed_future(None)
        return self._bitmap_reader.visit_equal(field_ref, literal)

    def visit_arrays_overlap(
        self, field_ref: FieldRef, literals: List[object]
    ) -> 'Future[Optional[GlobalIndexResult]]':
        if self._is_row_array or self._key_serializer is None:
            return _completed_future(None)
        non_null = [lit for lit in literals if lit is not None]
        if not non_null:
            return _completed_future(GlobalIndexResult.create_empty())
        for lit in non_null:
            if _encode_exact_key(
                self._element_type, self._key_serializer, lit, allow_submicro_ts=False
            ) is None:
                return _completed_future(None)
        return self._bitmap_reader.visit_in(field_ref, non_null)

    def visit_array_contains_all(
        self, field_ref: FieldRef, literals: List[object]
    ) -> 'Future[Optional[GlobalIndexResult]]':
        if self._is_row_array or self._key_serializer is None:
            return _completed_future(None)
        if not literals:
            return _completed_future(None)
        for lit in literals:
            if lit is None:
                return _completed_future(GlobalIndexResult.create_empty())
            if _encode_exact_key(
                self._element_type, self._key_serializer, lit, allow_submicro_ts=False
            ) is None:
                return _completed_future(None)
        return self._bitmap_reader.visit_all_keys(field_ref, list(literals))

    def visit_non_field_leaf(self, predicate: Predicate) -> 'Future[Optional[GlobalIndexResult]]':
        if not self._is_row_array or predicate.method not in ARRAY_METHODS:
            return _completed_future(None)
        if not isinstance(predicate.literals, ArrayLiterals) or predicate.literals.child_id is None:
            return _completed_future(None)

        child_id = predicate.literals.child_id
        child_field = self._child_fields_by_id.get(child_id)
        if child_field is None or child_id not in self._indexed_children:
            return _completed_future(None)

        all_match = predicate.method == 'arrayContainsAll'
        if all_match and not predicate.literals:
            return _completed_future(None)

        try:
            child_serializer = create_serializer(child_field.type)
        except ValueError:
            return _completed_future(None)

        keys: List[bytes] = []
        seen: Set[bytes] = set()
        for literal in predicate.literals:
            if literal is None:
                if all_match:
                    return _completed_future(GlobalIndexResult.create_empty())
                continue
            child_bytes = _encode_exact_key(
                child_field.type, child_serializer, literal, allow_submicro_ts=True
            )
            if child_bytes is None:
                return _completed_future(None)
            encoded = field_key(child_id, child_bytes)
            if encoded not in seen:
                seen.add(encoded)
                keys.append(encoded)

        if not keys:
            return _completed_future(GlobalIndexResult.create_empty())

        field_ref = FieldRef(predicate.index, predicate.field, str(self._element_type))
        if all_match:
            return self._bitmap_reader.visit_all_keys(field_ref, keys)
        if len(keys) == 1:
            return self._bitmap_reader.visit_equal(field_ref, keys[0])
        return self._bitmap_reader.visit_in(field_ref, keys)

    def close(self) -> None:
        self._bitmap_reader.close()
