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

"""Look up complete LeRobot video spans using the frame table's scalar and video indexes."""

from bisect import bisect_right
from contextlib import closing

from pypaimon.execution.python.manifest.index_manifest_file import IndexManifestFile
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.python.common import table_options as py_options
from pypaimon.common.options.core_options import GlobalIndexSearchMode
from pypaimon.execution.python.globalindex.btree.btree_index_reader import BTreeIndexReader
from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import DataEvolutionGlobalIndexScanner
from pypaimon.execution.python.globalindex.index_freshness import key_indexes_are_fresh
from pypaimon.execution.python.globalindex.key_serializer import create_serializer
from pypaimon.execution.python.read.split_read import DataEvolutionSplitRead
from pypaimon.globalindex.global_index_meta import GlobalIndexIOMeta
from pypaimon.table.source.indexed_split import IndexedSplit
from pypaimon.globalindex.sorted_index_file_meta import SortedIndexFileMeta
from pypaimon.multimodal.lerobot.episode_clips import _VideoSpan, append_video_columns
from pypaimon.multimodal.video_clip import VideoClipDescriptor
from pypaimon.execution.python.snapshot.time_travel_util import TimeTravelUtil
from pypaimon.utils.range import Range


_FRAME_KEYS = ("dataset_id", "index", "episode_index", "frame_index")


def _aligned_frame_keys(files):
    # The scalar indexes locate rows by dataset_id and index. If the other
    # frame keys were updated separately, only a regular read can recover
    # the current Episode membership and frame order.
    found = False
    for file in files:
        cols = file.write_cols
        if not cols:
            return False
        if not any(key in cols for key in _FRAME_KEYS):
            continue
        if not all(key in cols for key in _FRAME_KEYS):
            return False
        seq = file.write_cols_sequences
        if seq and (len(seq) != len(cols) or len({seq[cols.index(k)] for k in _FRAME_KEYS}) != 1):
            return False
        found = True
    return found


class EpisodeVideoIndex:
    """Reuse one source's row bitmap and pruned index files across metadata windows."""

    @classmethod
    def create(cls, table, dataset_id, names):
        options = table.options
        if (options.query_auth_enabled or not options.get(py_options.GLOBAL_INDEX_ENABLED)
                or not options.get(CoreOptions.DATA_EVOLUTION_ENABLED)
                or not options.get(CoreOptions.ROW_TRACKING_ENABLED)
                or options.get(CoreOptions.DELETION_VECTORS_ENABLED)
                or options.get(py_options.GLOBAL_INDEX_FILTER_REFINE_FROM_DATA)
                or not set(names).issubset(options.video_frame_fields())):
            return None
        fields = {f.name: f for f in table.fields}
        keys = ["dataset_id", "index"]
        if not all(k in fields for k in _FRAME_KEYS):
            return None
        snapshot = TimeTravelUtil.resolve_snapshot(table)
        if snapshot is None or not snapshot.next_row_id or not key_indexes_are_fresh(table, snapshot, keys, None):
            return None
        dataset_field, index_field = (fields[k] for k in keys)
        ids = {dataset_field.id, index_field.id}

        def relevant(entry):
            file = entry.index_file
            meta = file.global_index_meta
            return (file.index_type == "btree" and meta and not meta.extra_field_ids
                    and meta.index_field_id in ids)

        files = [e.index_file for e in IndexManifestFile(table).read_snapshot(snapshot, relevant)]
        if not files:
            return None
        predicate = table.new_read_builder().new_predicate_builder().equal("dataset_id", dataset_id)
        with DataEvolutionGlobalIndexScanner.create(table, index_files=files, snapshot=snapshot) as scanner:
            # A normal scan also includes uncovered rows and refines candidates by
            # reading data. A descriptor-only lookup cannot skip those checks.
            if scanner.unindexed_ranges(predicate, search_mode=GlobalIndexSearchMode.FULL,
                                        contributing_field_ids=ids):
                return None
            source = scanner.scan_with_coverage(predicate)
            if (source is None or source.contributing_field_ids != {dataset_field.id}
                    or not source.result.is_exact() or source.result.is_empty()):
                return None
            rows = source.result.results()
        return cls(table, names, index_field, rows, files)

    def __init__(self, table, names, field, rows, files):
        self.table = table
        self.names = names
        self.rows = rows
        self.serializer = create_serializer(field.type)
        self.path = table.path_factory().index_path()
        self.shards = []
        for file in files:
            meta = file.global_index_meta
            if meta.index_field_id != field.id:
                continue
            physical = Range(meta.row_range_start, meta.row_range_end)
            if not rows.range_cardinality(physical.from_, physical.to):
                continue
            bounds = SortedIndexFileMeta.deserialize(meta.index_meta)
            if bounds.only_nulls():
                continue
            keys = Range(self.serializer.deserialize(bounds.first_key), self.serializer.deserialize(bounds.last_key))
            io = GlobalIndexIOMeta(file.file_name, file.file_size, meta.index_meta, file.external_path)
            self.shards.append((physical, keys, io))
        self.shards.sort(key=lambda s: (s[0].from_, s[1].from_))

    def _entries(self, ranges):
        for physical, keys, io in self.shards:
            selected = Range.and_([keys], ranges)
            if not selected:
                continue
            with closing(BTreeIndexReader(self.serializer, self.table.file_io, self.path, io)) as reader:
                for interval in selected:
                    for key, offset in reader.iter_key_row_ids(interval.from_, interval.to):
                        row = physical.from_ + offset
                        if not physical.contains(row):
                            raise ValueError("BTree posting outside the indexed shard.")
                        if row in self.rows:
                            yield key, row

    def _locate(self, metadata):
        # The source-local index may restart at zero for each Dataset. Neither a
        # contiguous bitmap nor matching endpoints proves that intermediate keys
        # map to successive physical rows. Check each posting in order, keeping
        # only two integers per Episode and never scanning gaps between requests.
        columns = ("dataset_from_index", "dataset_to_index", "length", "episode_index")
        requests = []
        for start, stop, length, ep in zip(*(metadata[k].to_pylist() for k in columns)):
            if (type(start) is not int or type(stop) is not int or start < 0 or
                    stop <= start or stop - start != length):
                return None
            requests.append((start, stop, ep))
        requests.sort()
        if any(a[1] > b[0] for a, b in zip(requests, requests[1:])):
            return None
        starts = [r[0] for r in requests]
        next_key = starts.copy()
        first = [None] * len(starts)
        ranges = Range.sort_and_merge_overlap([Range(a, b - 1) for a, b, _ in requests])
        for key, row in self._entries(ranges):
            i = bisect_right(starts, key) - 1
            if i < 0 or key != next_key[i] or key >= requests[i][1]:
                return None
            if first[i] is None:
                first[i] = row
            elif row != first[i] + key - starts[i]:
                return None
            next_key[i] += 1
        if next_key != [r[1] for r in requests]:
            return None
        located = sorted((row, row + b - a, ep) for row, (a, b, ep) in zip(first, requests))
        if any(a[1] > b[0] for a, b in zip(located, located[1:])):
            return None
        return located

    def lookup(self, metadata, columns):
        """Return None if the caller must use the regular frame reader."""
        located = self._locate(metadata)
        if not located:
            return None
        ranges = Range.sort_and_merge_overlap([Range(a, b - 1) for a, b, _ in located])
        # Include key providers in the file plan for the metadata check below.
        scan = self.table.new_read_builder().with_projection([*self.names, *_FRAME_KEYS]).new_scan()
        starts = [a for a, _, _ in located]
        spans = []
        for split in scan.with_row_ranges(ranges).plan().splits():
            if not isinstance(split, IndexedSplit) or any(split.data_split().data_deletion_files or []):
                return None
            if not _aligned_frame_keys(split.data_split().files):
                return None
            indexes = DataEvolutionSplitRead.video_indexes(self.table, split, self.names)
            if not indexes:
                return None
            for region in split.row_ranges():
                i = max(0, bisect_right(starts, region.from_) - 1)
                while i < len(located) and starts[i] <= region.to:
                    start, stop, ep = located[i]
                    lo, hi = max(start, region.from_), min(stop, region.to + 1)
                    if lo < hi:
                        heads = []
                        for index in indexes:
                            clip = VideoClipDescriptor.merge(
                                VideoClipDescriptor(frame, size) for frame, size in index.frame_ranges(lo, hi))
                            heads.append(clip.first_frame.serialize())
                        spans.append(_VideoSpan(ep, lo - start, hi - lo, heads))
                    i += 1
        return append_video_columns(metadata, spans, self.names, columns)
