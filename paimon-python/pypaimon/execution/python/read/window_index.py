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

"""Select contiguous frames within each group in a sorted window dataset."""

from bisect import bisect_right
from dataclasses import dataclass

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc


@dataclass(frozen=True)
class WindowSelection:
    row_ids: pa.Int64Array
    indices: pa.FixedSizeListArray
    is_pad: pa.FixedSizeListArray


@dataclass(frozen=True)
class PythonWindowIndex:
    row_ids: pa.Int64Array
    groups: pa.RecordBatch
    anchors: pa.RecordBatch

    @staticmethod
    def plan(index, bounds, *, stride, boundary, anchor_row_ids):
        plan = _WindowPlanner(index, bounds, stride, boundary, anchor_row_ids)
        return PythonWindowIndex(plan.row_ids, plan.groups, plan.anchors)

    def select(self, anchors, offsets, *, padding="edge"):
        positions, indices, is_pad = {}, [], []
        starts = self.groups["start"].to_numpy()
        ids = self.row_ids.to_numpy()
        for anchor in anchors:
            anchor = int(anchor)
            next_group = bisect_right(starts, anchor)
            first = int(starts[next_group - 1])
            end = (int(starts[next_group]) if next_group < len(starts)
                   else len(self.row_ids))
            for delta in offsets:
                pos = anchor + delta
                clipped = min(max(pos, first), end - 1)
                is_pad.append(pos != clipped)
                if padding == "constant" and pos != clipped:
                    indices.append(None)
                else:
                    row_id = int(ids[clipped])
                    indices.append(positions.setdefault(row_id, len(positions)))
        return WindowSelection(
            pa.array(list(positions), type=pa.int64()),
            pa.FixedSizeListArray.from_arrays(pa.array(indices, type=pa.int64()), len(offsets)),
            pa.FixedSizeListArray.from_arrays(pa.array(is_pad, type=pa.bool_()), len(offsets)),
        )


class _WindowPlanner:
    def __init__(self, index, bounds, stride, boundary, anchor_row_ids):
        self.bounds = bounds
        self.stride = stride
        self.boundary = boundary
        group, self.order_key, row_id = index.schema.names
        try:
            ordered = index.sort_by([(group, "ascending"), (self.order_key, "ascending")])
        except pa.ArrowNotImplementedError:
            raise ValueError("%s values must be mutually orderable." % group)
        self.row_ids = ordered[row_id]
        keys = ordered[group]
        orders = _integer_numpy(ordered[self.order_key])
        self._group_starts = _group_starts(keys)
        self._group_lengths = np.diff(np.append(self._group_starts, len(self.row_ids)))
        group_keys = keys.take(pa.array(self._group_starts, type=pa.int64()))
        self._group_keys = group_keys.to_pylist()
        self._group_first_orders = orders[self._group_starts]
        self._validate_contiguity(orders)
        groups, starts = self._build_anchors(_anchor_mask(self.row_ids, anchor_row_ids))
        self.groups = pa.record_batch([group_keys, self._group_first_orders, self._group_starts,
                                       self._group_lengths], names=["key", "order", "start", "length"])
        self.anchors = pa.record_batch([groups, starts], names=["group", "start"])

    def _validate_contiguity(self, order_values):
        if len(order_values) < 2:
            return
        same_group = np.ones(len(order_values) - 1, dtype=bool)
        same_group[self._group_starts[1:] - 1] = False
        steps = np.diff(order_values)
        duplicate = same_group & (steps == 0)
        if duplicate.any():
            position = int(np.flatnonzero(duplicate)[0])
            raise ValueError(
                "Group %s has duplicate order value %r in %s."
                % (self._group_of(position),
                   int(order_values[position]), self.order_key))
        broken = same_group & (steps != 1)
        if broken.any():
            position = int(np.flatnonzero(broken)[0])
            raise ValueError(
                "Group %s is not contiguous in %s: %s followed by %s."
                % (self._group_of(position), self.order_key,
                   int(order_values[position]), int(order_values[position + 1])))

    def _group_of(self, position):
        group_index = int(np.searchsorted(
            self._group_starts, position, side="right")) - 1
        return self._group_keys[group_index]

    def _build_anchors(self, anchor_mask):
        groups = []
        starts = []
        minimum, maximum = self.bounds
        for group_index, length in enumerate(self._group_lengths):
            length = int(length)
            positions = np.arange(0, length, self.stride, dtype=np.int64)
            if anchor_mask is not None:
                positions = positions[
                    anchor_mask[self._group_starts[group_index] + positions]]
            lower = min(length, max(0, -minimum))
            upper = max(0, min(length, length - maximum))
            valid = (positions >= lower) & (positions < upper)
            incomplete = np.flatnonzero(~valid)
            if incomplete.size:
                if self.boundary == "error":
                    first = int(incomplete[0])
                    raise ValueError(
                        "Group %s has an incomplete window at %s: "
                        "offset bounds=[%d, %d]."
                        % (self._group_keys[group_index],
                           int(self._group_first_orders[group_index])
                           + int(positions[first]),
                           minimum, maximum))
                if self.boundary == "drop":
                    positions = positions[valid]
            if positions.size:
                groups.append(np.full(positions.size, group_index, dtype=np.int64))
                starts.append(positions)
        if not groups:
            empty = np.zeros(0, dtype=np.int64)
            return empty, empty.copy()
        return np.concatenate(groups), np.concatenate(starts)


def _integer_numpy(array):
    # Cast narrow widths so differences of adjacent values cannot overflow.
    if not pa.types.is_uint64(array.type):
        array = array.cast(pa.int64())
    return array.to_numpy(zero_copy_only=False)


def _group_starts(group_values):
    count = len(group_values)
    if not count:
        return np.zeros(0, dtype=np.int64)
    changed = pc.not_equal(
        group_values.slice(1), group_values.slice(0, count - 1))
    return np.concatenate((
        [0],
        np.flatnonzero(changed.to_numpy(zero_copy_only=False)) + 1,
    )).astype(np.int64, copy=False)


def _anchor_mask(row_ids, selection):
    if selection is None:
        return None
    selected = selection
    mask = pc.is_in(row_ids, value_set=selected)
    missing = selected.filter(pc.invert(pc.is_in(
        selected, value_set=row_ids.filter(mask))))
    if len(missing):
        raise ValueError(
            "anchor_row_ids contains IDs outside the context query: %s."
            % missing.slice(0, 10).to_pylist())
    return mask.to_numpy(zero_copy_only=False)
