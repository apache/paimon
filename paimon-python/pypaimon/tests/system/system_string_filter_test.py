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

"""Exact string filtering on in-memory system-table metadata."""

from datetime import datetime, timezone, tzinfo
from unittest.mock import patch

import pandas as pd
import pyarrow as pa
import pytest

from pypaimon.common.predicate import Predicate
from pypaimon.schema.data_types import AtomicType, DataField, RowType
from pypaimon.table.system.system_table_scan import SystemSplit
from pypaimon.tests.system.system_table_test import (
    _ArraySystemTable, _DataSystemTable, _fake_base)


class _StringSystemTable(_DataSystemTable):

    def _build_arrow_table(self):
        return pa.table({
            "id": pa.array(range(1, 11), type=pa.int32()),
            "name": pa.array([
                "skip.orc", "data-1.parquet", "data-2.orc", "other.parquet",
                None, "", "DATA-3.parquet", "metric_100%", "\u6587\u4ef6.parquet", "path\\file",
            ]),
        })


class _TimestampExtensionType(pa.ExtensionType):
    def __arrow_ext_serialize__(self):
        return b""

    @classmethod
    def __arrow_ext_deserialize__(cls, storage_type, serialized):
        return cls(storage_type, "test.timestamp")


@pytest.fixture
def table():
    return _StringSystemTable(_fake_base())


def _read(builder):
    return builder.new_read().to_arrow(builder.new_scan().plan().splits())


def test_not_like_and_is_nan_on_system_table(table):
    builder = table.new_read_builder()
    pb = builder.new_predicate_builder()
    predicate = pb.or_predicates([pb.not_like('name', '%.parquet'), pb.is_nan('id')])
    result = _read(builder.with_filter(predicate).with_projection(['id']))
    assert result.column('id').to_pylist() == [1, 3, 6, 8, 10]


@pytest.mark.parametrize("method,pattern,expected", [
    ("startswith", "data-", [2, 3]),
    ("endswith", ".parquet", [2, 4, 7, 9]),
    ("contains", "parquet", [2, 4, 7, 9]),
    ("like", "data-_.parquet", [2]),
])
@pytest.mark.parametrize("combination", ["leaf", "and", "or"])
def test_string_predicates_and_combinations(table, method, pattern, expected, combination):
    builder = table.new_read_builder()
    pb = builder.new_predicate_builder()
    predicate = getattr(pb, method)("name", pattern)
    if combination == "and":
        predicate = pb.and_predicates([predicate, pb.greater_than("id", 2)])
        expected = [i for i in expected if i > 2]
    elif combination == "or":
        predicate = pb.or_predicates([pb.equal("id", 1), predicate])
        expected = [1] + expected
    result = _read(builder.with_filter(predicate).with_projection(["id"]))
    assert result.column("id").to_pylist() == expected


@pytest.mark.parametrize("method,field,args,expected", [
    ("equal", "id", [pa.scalar(2)], [2]),
    ("equal", "name", [pa.scalar("data-1.parquet")], [2]),
    ("less_than", "id", [pa.scalar(3)], [1, 2]),
    ("between", "id", [2, pa.scalar(3)], [2, 3]),
    ("is_in", "id", [[pa.scalar(2), 3]], [2, 3]),
    ("is_not_in", "id", [[pa.scalar(2)]], [1, 3, 4, 5, 6, 7, 8, 9, 10]),
    ("is_not_in", "id", [[pa.scalar(None, type=pa.int32()), 2]], []),
])
def test_mixed_filter_with_arrow_scalar_literals(table, method, field, args, expected):
    builder = table.new_read_builder()
    pb = builder.new_predicate_builder()
    leaf = getattr(pb, method)(field, *args)
    original_literals = leaf.literals
    original_values = tuple(leaf.literals)
    predicate = pb.or_predicates([pb.contains("name", "missing"), leaf])
    result = _read(builder.with_filter(predicate).with_projection(["id"]))
    assert result.column("id").to_pylist() == expected
    assert leaf.literals is original_literals
    assert all(value is original for value, original in zip(leaf.literals, original_values))


@pytest.mark.parametrize("method,expected", [
    ("equal", [2]), ("not_equal", [1, 3]), ("less_than", [1]),
    ("less_or_equal", [1, 2]), ("greater_than", [3]), ("greater_or_equal", [2, 3]),
])
def test_timestamp_scalar_comparisons(table, method, expected):
    fields = table.row_type().fields + [DataField(2, "event_time", AtomicType("TIMESTAMP(3)"))]
    rows = table._build_arrow_table().slice(0, 4).append_column(
        "event_time", pa.array([1767225600000, 1767312000000, 1767398400000, None],
                               type=pa.timestamp("ms")))
    with patch.object(table, "row_type", return_value=RowType(False, fields)):
        for literal in [rows.column("event_time")[1], datetime(2026, 1, 2)]:
            builder = table.new_read_builder()
            pb = builder.new_predicate_builder()
            builder.with_filter(pb.and_predicates([
                pb.contains("name", "."), getattr(pb, method)("event_time", literal),
            ])).with_projection(["id"])
            result = builder.new_read().to_arrow([SystemSplit(rows)])
            assert result.column("id").to_pylist() == expected


@pytest.mark.parametrize("value", [-2 ** 63, -2 ** 63 + 1])
@pytest.mark.parametrize("method", ["greater_than", "not_equal"])
@pytest.mark.parametrize("encodings", [
    (), ("dictionary",), ("dictionary", "dictionary"), ("union",), ("run_end",),
    ("union", "dictionary"), ("extension",),
], ids=lambda encodings: "-".join(encodings) or "plain")
def test_timestamp_scalar_lower_bound(table, value, method, encodings):
    fields = table.row_type().fields + [DataField(2, "event_time", AtomicType("TIMESTAMP(3)"))]
    # Year 9999 still fits the column; scaling it to int64 ns would overflow.
    rows = table._build_arrow_table().slice(0, 4).append_column(
        "event_time", pa.array([0, 1, 253402300799999, None], type=pa.timestamp("ms")))
    values = pa.array([value], type=pa.timestamp("ns"))
    for encoding in encodings:
        if encoding == "dictionary":
            values = pa.DictionaryArray.from_arrays([0], values)
        elif encoding == "union":
            values = pa.UnionArray.from_dense(pa.array([0], pa.int8()), pa.array([0], pa.int32()), [values])
        elif encoding == "extension":
            extension = _TimestampExtensionType(values.type, "test.timestamp")
            values = pa.ExtensionArray.from_storage(extension, values)
        else:
            if not hasattr(pa, "RunEndEncodedArray"):
                pytest.skip("PyArrow does not support run-end encoding")
            values = pa.RunEndEncodedArray.from_arrays(pa.array([1], pa.int16()), values)
    literal = values[0]
    with patch.object(table, "row_type", return_value=RowType(False, fields)):
        builder = table.new_read_builder()
        pb = builder.new_predicate_builder()
        leaf = getattr(pb, method)("event_time", literal)
        original_literals = leaf.literals
        predicate = pb.and_predicates([pb.contains("name", "."), leaf])
        builder.with_filter(predicate).with_projection(["id", "event_time"])
        result = builder.new_read().to_arrow([SystemSplit(rows)])
    assert result.column("id").to_pylist() == [1, 2, 3]
    assert result.column("event_time").equals(rows.column("event_time").slice(0, 3))
    assert leaf.literals is original_literals
    assert leaf.literals[0] is literal


@pytest.mark.parametrize("method,expected", [
    ("equal", [2]), ("not_equal", [1, 3, 4]), ("greater_than", [3, 4]),
    ("is_in", [1, 2, 3]), ("is_not_in", [4]),
    ("between", [1, 2, 3]), ("not_between", [4]),
])
@pytest.mark.parametrize("epoch", [datetime(1970, 1, 1), pd.Timestamp(0, unit="ns")])
def test_timestamp_filter_preserves_precision_and_mixed_literals(table, method, expected, epoch):
    fields = table.row_type().fields + [DataField(2, "event_time", AtomicType("TIMESTAMP(9)"))]
    rows = table._build_arrow_table().slice(0, 5).append_column(
        "event_time", pa.array([-1, 0, 1, 2, None], type=pa.timestamp("ns")))
    if method in ("is_in", "is_not_in"):
        arguments = [[epoch, pa.scalar(-1, pa.timestamp("ns")), pd.Timestamp(1, unit="ns").to_datetime64(),
                      datetime(1970, 1, 1, tzinfo=timezone.utc)]]
    elif method in ("between", "not_between"):
        arguments = [pa.scalar(-1, pa.timestamp("ns")), pa.scalar(1, pa.timestamp("ns"))]
    else:
        arguments = [epoch]
    with patch.object(table, "row_type", return_value=RowType(False, fields)):
        builder = table.new_read_builder()
        pb = builder.new_predicate_builder()
        builder.with_filter(pb.and_predicates([
            pb.contains("name", "."), getattr(pb, method)("event_time", *arguments),
        ])).with_projection(["id"])
        result = builder.new_read().to_arrow([SystemSplit(rows)])
    assert result.column("id").to_pylist() == expected


@pytest.mark.parametrize("unit,one_second", [("s", 1), ("ms", 1000), ("us", 1000000), ("ns", 1000000000)])
@pytest.mark.parametrize("method,expected", [("is_in", [1, 2]), ("is_not_in", [])])
def test_timestamp_filter_units_and_null_literals(table, unit, one_second, method, expected):
    fields = table.row_type().fields + [DataField(2, "event_time", AtomicType("TIMESTAMP(3)"))]
    rows = table._build_arrow_table().slice(0, 4).append_column(
        "event_time", pa.array([0, 1000, 1001, None], type=pa.timestamp("ms")))
    literals = [datetime(1970, 1, 1), pa.scalar(one_second, pa.timestamp(unit)),
                pa.scalar(None, pa.timestamp(unit))]
    with patch.object(table, "row_type", return_value=RowType(False, fields)):
        builder = table.new_read_builder()
        pb = builder.new_predicate_builder()
        builder.with_filter(pb.and_predicates([
            pb.contains("name", "."), getattr(pb, method)("event_time", literals),
        ])).with_projection(["id"])
        result = builder.new_read().to_arrow([SystemSplit(rows)])
    assert result.column("id").to_pylist() == expected


@pytest.mark.parametrize("literal", [
    0, datetime(1970, 1, 1, tzinfo=timezone.utc),
    pa.scalar(0, pa.timestamp("ms", tz="UTC")), pd.NaT,
])
def test_timestamp_filter_keeps_incompatible_literals_separate(table, literal):
    fields = table.row_type().fields + [DataField(2, "event_time", AtomicType("TIMESTAMP(3)"))]
    rows = table._build_arrow_table().slice(0, 1).append_column(
        "event_time", pa.array([0], type=pa.timestamp("ms")))
    with patch.object(table, "row_type", return_value=RowType(False, fields)):
        builder = table.new_read_builder()
        pb = builder.new_predicate_builder()
        builder.with_filter(pb.and_predicates([
            pb.contains("name", "."), pb.equal("event_time", literal),
            pb.equal("event_time", datetime(1970, 1, 1)),
        ])).with_projection(["id"])
        result = builder.new_read().to_arrow([SystemSplit(rows)])
    assert result.num_rows == 0


@pytest.mark.parametrize("mixed", [False, True])
def test_timestamp_filter_short_circuits_incompatible_literals(table, mixed):
    fields = table.row_type().fields + [DataField(2, "event_time", AtomicType("TIMESTAMP(3)"))]
    # Year 10000 cannot be converted to datetime, even on a skipped branch.
    rows = table._build_arrow_table().slice(0, 2).append_column(
        "event_time", pa.array([0, 253402300800000], type=pa.timestamp("ms")))
    literal = pa.scalar(-2 ** 63 + 1, pa.timestamp("ns", tz=None if mixed else "UTC"))
    with patch.object(table, "row_type", return_value=RowType(False, fields)):
        builder = table.new_read_builder()
        pb = builder.new_predicate_builder()
        leaves = [pb.contains("name", "."), pb.equal("event_time", literal)]
        if mixed:
            leaves.append(pb.equal("event_time", datetime(1970, 1, 1, tzinfo=timezone.utc)))
        builder.with_filter(pb.or_predicates(leaves)).with_projection(["id"])
        result = builder.new_read().to_arrow([SystemSplit(rows)])
    assert result.column("id").to_pylist() == [1, 2]


@pytest.mark.parametrize("error", [OverflowError, ValueError, RuntimeError])
@pytest.mark.parametrize("combination,pattern,expected", [
    ("or", ".", [1, 2]), ("and", "missing", []),
])
def test_timestamp_filter_offset_failure_keeps_short_circuit(table, error, combination, pattern, expected):
    class UnrepresentableOffset(tzinfo):
        def utcoffset(self, value):
            # Real local time zones can overflow while evaluating datetime.min.
            raise error("date value out of range")

    fields = table.row_type().fields + [DataField(2, "event_time", AtomicType("TIMESTAMP(3)"))]
    rows = table._build_arrow_table().slice(0, 2).append_column(
        "event_time", pa.array([0, 0], type=pa.timestamp("ms")))
    literal = datetime.min.replace(tzinfo=UnrepresentableOffset())
    with patch.object(table, "row_type", return_value=RowType(False, fields)):
        builder = table.new_read_builder()
        pb = builder.new_predicate_builder()
        leaf = pb.equal("event_time", literal)
        builder.with_filter(getattr(pb, combination + "_predicates")([
            pb.contains("name", pattern), leaf,
        ])).with_projection(["id"])
        result = builder.new_read().to_arrow([SystemSplit(rows)])
        assert result.column("id").to_pylist() == expected
        # When the branch is reached, preserve the original comparison error.
        builder.with_filter(pb.or_predicates([pb.contains("name", "missing"), leaf]))
        with pytest.raises(error, match="date value out of range"):
            builder.new_read().to_arrow([SystemSplit(rows)])


@pytest.mark.parametrize("value", [-2 ** 63, -2 ** 63 + 1])
@pytest.mark.parametrize("tz", [None, "UTC"])
@pytest.mark.parametrize("use_union", [False, True])
def test_timestamp_filter_uses_fallback_only_for_incompatible_comparisons(table, value, tz, use_union):
    fields = table.row_type().fields + [DataField(2, "event_time", AtomicType("TIMESTAMP(3)"))]
    rows = table._build_arrow_table().slice(0, 1).append_column(
        "event_time", pa.array([0], type=pa.timestamp("ms")))
    with patch.object(table, "row_type", return_value=RowType(False, fields)):
        builder = table.new_read_builder()
        pb = builder.new_predicate_builder()
        values = pa.array([value], type=pa.timestamp("ns", tz=tz))
        if use_union:
            values = pa.UnionArray.from_sparse(pa.array([0], pa.int8()), [values])
        literal = values[0]
        builder.with_filter(pb.or_predicates([
            pb.equal("event_time", 0), pb.greater_than("event_time", literal),
            pb.contains("name", "missing"),
        ]))
        if tz is None:
            result = builder.new_read().to_arrow([SystemSplit(rows)])
            assert result.column("id").to_pylist() == [1]
        else:
            with pytest.raises(TypeError):
                builder.new_read().to_arrow([SystemSplit(rows)])


@pytest.mark.parametrize("method", ["equal", "like"])
@pytest.mark.parametrize("leaf_count", [256, 257, 1024])
def test_large_exact_string_filters(table, method, leaf_count):
    builder = table.new_read_builder()
    pb = builder.new_predicate_builder()
    leaves = [getattr(pb, method)("name", "missing-" + str(i)) for i in range(leaf_count - 1)]
    leaves.append(getattr(pb, method)("name", "data-1.parquet"))
    builder.with_filter(pb.or_predicates(leaves)).with_projection(["id"])
    assert _read(builder).to_pydict() == {"id": [2]}


@pytest.mark.parametrize("method", [
    "equal", "not_equal", "less_than", "less_or_equal", "greater_than", "greater_or_equal",
])
@pytest.mark.parametrize("field", ["id", "name"])
@pytest.mark.parametrize("combination", ["and", "or"])
@pytest.mark.parametrize("leaf_count", [1, 257])
def test_mixed_null_comparisons_preserve_arrow_semantics(table, method, field, combination, leaf_count):
    builder = table.new_read_builder()
    pb = builder.new_predicate_builder()
    comparison = getattr(pb, method)(field, None)
    comparison = pb.or_predicates([comparison] * leaf_count)
    assert _read(builder.with_filter(comparison)).num_rows == 0
    predicate = getattr(pb, combination + "_predicates")([
        comparison, pb.contains("name", "parquet"),
    ])
    result = _read(builder.with_filter(predicate).with_projection(["id"]))
    assert result.column("id").to_pylist() == ([] if combination == "and" else [2, 4, 7, 9])


@pytest.mark.parametrize("method,literals,expected", [
    ("between", [None, 3], []),
    ("between", [3, None], []),
    ("between", [None, None], []),
    ("not_between", [None, 3], []),
    ("not_between", [3, None], []),
    ("not_between", [None, None], []),
    ("is_in", [[None, 2]], [2]),
    ("is_in", [[None]], []),
    ("is_not_in", [[None, 2]], []),
])
@pytest.mark.parametrize("combination", ["and", "or"])
@pytest.mark.parametrize("leaf_count", [1, 257])
def test_mixed_null_range_and_set_comparisons(table, method, literals, expected, combination, leaf_count):
    builder = table.new_read_builder()
    pb = builder.new_predicate_builder()
    comparison = getattr(pb, method)("id", *literals)
    comparison = pb.or_predicates([comparison] * leaf_count)
    assert _read(builder.with_filter(comparison)).column("id").to_pylist() == expected
    predicate = getattr(pb, combination + "_predicates")([
        comparison, pb.contains("name", "parquet"),
    ])
    string_ids = {2, 4, 7, 9}
    expected = sorted(set(expected) & string_ids if combination == "and" else set(expected) | string_ids)
    assert _read(builder.with_filter(predicate)).column("id").to_pylist() == expected


@pytest.mark.parametrize("method,pattern,expected", [
    ("startswith", "", [1, 2, 3, 4, 6, 7, 8, 9, 10]),
    ("endswith", "", [1, 2, 3, 4, 6, 7, 8, 9, 10]),
    ("contains", "", [1, 2, 3, 4, 6, 7, 8, 9, 10]),
    ("like", "%", [1, 2, 3, 4, 6, 7, 8, 9, 10]),
    ("like", "", [6]),
    ("contains", "%", [8]),
    ("contains", "_", [8]),
    ("contains", "\u6587\u4ef6", [9]),
    ("like", r"metric\_100\%", [8]),
    ("like", r"path\\file", [10]),
    ("like", "%.parquet", [2, 4, 7, 9]),
    ("like", "missing%", []),
])
def test_string_matching_edge_cases(table, method, pattern, expected):
    builder = table.new_read_builder()
    predicate = getattr(builder.new_predicate_builder(), method)("name", pattern)
    assert _read(builder.with_filter(predicate)).column("id").to_pylist() == expected


@pytest.mark.parametrize("pattern,expected", [("a_b", [1, 2]), ("a%b", [1, 2]), ("a.b", [2])])
def test_like_wildcards_match_newlines_and_escape_regex_characters(table, pattern, expected):
    rows = pa.table({"id": pa.array([1, 2], type=pa.int32()), "name": ["a\nb", "a.b"]})
    with patch.object(table, "_build_arrow_table", return_value=rows):
        builder = table.new_read_builder()
        pb = builder.new_predicate_builder()
        predicate = pb.and_predicates([pb.like("name", pattern), pb.greater_than("id", 0)])
        assert _read(builder.with_filter(predicate)).column("id").to_pylist() == expected


def test_nested_predicate_never_uses_lossy_arrow_conversion(table):
    builder = table.new_read_builder()
    pb = builder.new_predicate_builder()
    predicate = pb.and_predicates([
        pb.or_predicates([pb.contains("name", "parquet"), pb.is_null("name")]),
        pb.greater_than("id", 3),
    ])
    with patch.object(Predicate, "to_arrow", side_effect=AssertionError("Unsafe Arrow conversion")):
        result = _read(builder.with_filter(predicate))
    assert result.column("id").to_pylist() == [4, 5, 7, 9]


def test_combines_multiple_string_predicates(table):
    builder = table.new_read_builder()
    pb = builder.new_predicate_builder()
    predicate = pb.and_predicates([
        pb.or_predicates([pb.startswith("name", "data-"), pb.endswith("name", ".parquet")]),
        pb.contains("name", "parquet"),
    ])
    assert _read(builder.with_filter(predicate)).column("id").to_pylist() == [2, 4, 7, 9]


def test_does_not_convert_unrelated_columns_to_python(table):
    fields = table.row_type().fields + [DataField(2, "event_time", AtomicType("TIMESTAMP(6)"))]
    # Year 10000 fits Arrow timestamps but cannot be converted to datetime.
    rows = table._build_arrow_table().append_column(
        "event_time", pa.array([253402300800000000] * 10, type=pa.timestamp("us")))
    with patch.object(table, "row_type", return_value=RowType(False, fields)):
        with patch.object(table, "_build_arrow_table", return_value=rows):
            builder = table.new_read_builder()
            predicate = builder.new_predicate_builder().startswith("name", "data-")
            result = _read(builder.with_filter(predicate).with_projection(["id"]))
    assert result.to_pylist() == [{"id": 2}, {"id": 3}]


def test_string_filter_precedes_projection_and_global_limit(table):
    builder = table.new_read_builder()
    predicate = builder.new_predicate_builder().endswith("name", ".parquet")
    builder.with_filter(predicate).with_projection(["id"]).with_limit(2)
    rows = table._build_arrow_table()
    splits = [SystemSplit(rows.slice(0, 3)), SystemSplit(rows.slice(3))]
    assert builder.new_read().to_arrow(splits).to_pylist() == [{"id": 2}, {"id": 4}]


def test_projected_predicate_indices_are_rebound_without_mutation(table):
    builder = table.new_read_builder().with_projection(["name", "id"])
    pb = builder.new_predicate_builder()
    string_predicate = pb.startswith("name", "data-")
    predicate = pb.and_predicates([string_predicate, pb.equal("id", 3)])
    assert _read(builder.with_filter(predicate)).to_pylist() == [{"name": "data-2.orc", "id": 3}]
    assert string_predicate.index == 0


def test_large_projected_predicate_indices_are_rebound_without_mutation(table):
    builder = table.new_read_builder().with_projection(["name", "id"])
    pb = builder.new_predicate_builder()
    leaf = pb.equal("name", "data-2.orc")
    predicate = pb.and_predicates([leaf] * 256 + [pb.equal("id", 3)])
    assert _read(builder.with_filter(predicate)).to_pydict() == {"name": ["data-2.orc"], "id": [3]}
    assert leaf.index == 0


@pytest.mark.parametrize("value", [False, True])
def test_row_filter_with_constant_leaves(table, value):
    builder = table.new_read_builder()
    pb = builder.new_predicate_builder()
    builder.with_projection(["id"])
    constant = pb.always_true() if value else pb.always_false()
    expected = table._build_arrow_table().column("id").to_pylist() if value else []
    assert _read(builder.with_filter(constant)).column("id").to_pylist() == expected
    predicate = Predicate("and", None, None, [constant, pb.contains("name", "parquet")])
    assert _read(builder.with_filter(predicate)).column("id").to_pylist() == ([2, 4, 7, 9] if value else [])

    predicate = Predicate("or", None, None, [constant] * 257)
    assert _read(builder.with_filter(predicate)).column("id").to_pylist() == expected


@pytest.mark.parametrize("empty_splits", [False, True])
def test_large_filter_on_empty_input_keeps_projected_schema(table, empty_splits):
    builder = table.new_read_builder()
    pb = builder.new_predicate_builder()
    predicate = pb.or_predicates([pb.equal("name", "data-1.parquet") for _ in range(257)])
    builder.with_filter(predicate).with_projection(["id"])
    splits = [] if empty_splits else [SystemSplit(table._build_arrow_table().slice(0, 0))]
    result = builder.new_read().to_arrow(splits)
    assert result.num_rows == 0
    assert result.schema == pa.schema([pa.field("id", pa.int32(), nullable=False)])


@pytest.mark.parametrize("empty_splits", [False, True])
def test_string_filter_on_empty_input_keeps_projected_schema(table, empty_splits):
    builder = table.new_read_builder()
    predicate = builder.new_predicate_builder().contains("name", "parquet")
    builder.with_filter(predicate).with_projection(["id"])
    splits = [] if empty_splits else [SystemSplit(table._build_arrow_table().slice(0, 0))]
    result = builder.new_read().to_arrow(splits)
    assert result.num_rows == 0
    assert result.schema == pa.schema([pa.field("id", pa.int32(), nullable=False)])


@pytest.mark.parametrize("method,pattern", [
    ("startswith", "a"), ("endswith", "a"), ("contains", "a"), ("like", "a"),
    ("not_like", "a"), ("not_like", None),
])
@pytest.mark.parametrize("field", ["id", "tags"])
@pytest.mark.parametrize("empty_splits", [False, True])
def test_string_predicates_require_string_columns(method, pattern, field, empty_splits):
    builder = _ArraySystemTable(_fake_base()).new_read_builder()
    predicate = getattr(builder.new_predicate_builder(), method)(field, pattern)
    splits = [] if empty_splits else builder.new_scan().plan().splits()
    with pytest.raises(NotImplementedError, match="column"):
        builder.with_filter(predicate).new_read().to_arrow(splits)


@pytest.mark.parametrize("method", ["startswith", "endswith", "contains", "like", "not_like"])
@pytest.mark.parametrize("pattern", [None, 1, b"data"])
@pytest.mark.parametrize("empty_splits", [False, True])
def test_string_pattern_validation(table, method, pattern, empty_splits):
    builder = table.new_read_builder()
    predicate = getattr(builder.new_predicate_builder(), method)("name", pattern)
    splits = [] if empty_splits else builder.new_scan().plan().splits()
    reader = builder.with_filter(predicate).new_read()
    if method == "not_like" and pattern is None:
        assert reader.to_arrow(splits).num_rows == 0
    else:
        with pytest.raises(ValueError, match="string literal"):
            reader.to_arrow(splits)


@pytest.mark.parametrize("method", ["like", "not_like"])
@pytest.mark.parametrize("pattern", ["bad\\", r"bad\q"])
def test_invalid_like_escape_is_rejected_even_in_unused_branch(table, method, pattern):
    builder = table.new_read_builder()
    pb = builder.new_predicate_builder()
    predicate = pb.or_predicates([pb.is_not_null("id"), getattr(pb, method)("name", pattern)])
    with pytest.raises(ValueError, match="Invalid escape sequence"):
        _read(builder.with_filter(predicate))


@pytest.mark.parametrize("method", ["contains", "not_like"])
@pytest.mark.parametrize("literals", [None, [], ["a", "b"], [None, "b"]])
def test_string_pattern_requires_exactly_one_literal(table, method, literals):
    builder = table.new_read_builder()
    predicate = getattr(builder.new_predicate_builder(), method)("name", "a").new_literals(literals)
    with pytest.raises(ValueError, match="single string literal"):
        _read(builder.with_filter(predicate))


def test_unknown_predicate_is_rejected_in_unused_branch(table):
    builder = table.new_read_builder()
    pb = builder.new_predicate_builder()
    predicate = pb.or_predicates([
        pb.contains("name", ""), Predicate("unknown", 0, "id", []),
    ])
    with pytest.raises(ValueError, match="Unsupported predicate method"):
        _read(builder.with_filter(predicate))


@pytest.mark.parametrize("empty_splits", [False, True])
@pytest.mark.parametrize("method", ["unknown", "equal"])
def test_large_filter_validates_unused_branch(method, empty_splits):
    builder = _ArraySystemTable(_fake_base()).new_read_builder()
    pb = builder.new_predicate_builder()
    invalid = Predicate("unknown", 0, "id", []) if method == "unknown" else pb.equal("tags", ["a"])
    predicate = pb.or_predicates([pb.is_not_null("id") for _ in range(256)] + [invalid])
    builder.with_filter(predicate)
    splits = [] if empty_splits else builder.new_scan().plan().splits()
    error = ValueError if method == "unknown" else NotImplementedError
    message = "Unsupported predicate method" if method == "unknown" else "non-scalar"
    with pytest.raises(error, match=message):
        builder.new_read().to_arrow(splits)


@pytest.mark.parametrize("output", ["to_arrow", "to_pandas", "to_iterator", "to_record_batch_iterator"])
def test_string_filter_applies_to_all_outputs(table, output):
    builder = table.new_read_builder()
    predicate = builder.new_predicate_builder().startswith("name", "data-")
    builder.with_filter(predicate).with_projection(["id"]).with_limit(1)
    result = getattr(builder.new_read(), output)(builder.new_scan().plan().splits())
    if output == "to_pandas":
        result = result.to_dict("records")
    elif output == "to_iterator":
        result = list(result)
    elif output == "to_record_batch_iterator":
        result = pa.Table.from_batches(list(result)).to_pylist()
    else:
        result = result.to_pylist()
    assert result == [{"id": 2}]


def test_native_result_handoff_uses_string_filter(table):
    from types import SimpleNamespace

    table.base_table.options = SimpleNamespace(native_read_enabled=lambda: True)
    builder = table.new_read_builder()
    predicate = builder.new_predicate_builder().contains("name", "parquet")
    rows = table._build_arrow_table()
    with patch("pypaimon.execution.native.read.system_table.try_read_native_system_table", return_value=rows):
        with patch.object(table, "_build_arrow_table", side_effect=AssertionError("Metadata rebuilt")):
            assert _read(builder.with_filter(predicate)).column("id").to_pylist() == [2, 4, 7, 9]
