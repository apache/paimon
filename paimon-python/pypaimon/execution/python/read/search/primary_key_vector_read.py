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

from concurrent.futures import wait
from dataclasses import dataclass
from heapq import nsmallest
from itertools import islice

from pypaimon.execution.python.read.split_adapter import primary_key_plan
from pypaimon.execution.python.common import table_options as py_options
from pypaimon.execution.python.globalindex.vector_index_options import VectorIndexOptions
from pypaimon.common.options.core_options import GlobalIndexSearchMode
from pypaimon.execution.python.index.pk.primary_key_index_source_meta import PrimaryKeyIndexSourceMeta
from pypaimon.execution.python.read.search.primary_key_splits import _partition_bytes, _position_key
from pypaimon.table.source.primary_key_scored_result import PrimaryKeyScoredResult, PrimaryKeySearchPosition
from pypaimon.execution.python.read.search.vector_search_read import DataEvolutionVectorRead
from pypaimon.execution.python.read.search.vector_search_read import (
    _iter_arrow_scores)
from pypaimon.table.source.split import DataSplit
from pypaimon.table.source.indexed_split import IndexedSplit
from pypaimon.execution.python.deletionvectors.deletion_vector import DeletionVector
from pypaimon.table.source.search_types import PrimaryKeyVectorScanPlan, PrimaryKeyVectorSearchSplit
from pypaimon.table.source.vector_search_split import IndexVectorSearchSplit
from pypaimon.utils.roaring_bitmap import RoaringBitmap64

_UNSET = object()


class PrimaryKeyVectorRead(DataEvolutionVectorRead):
    """Search PK vector payloads and localize payload row ids to data files."""

    def _new_distributed_reader(self, executor):
        if type(self) is not PrimaryKeyVectorRead:
            raise ValueError("Custom vector readers must define their own distributed execution.")
        from pypaimon.execution.python.read.search.distributed_search import validate_query_vectors
        from pypaimon.execution.python.read.search.distributed_primary_key_vector_search import (
            DistributedPrimaryKeyVectorRead,
        )
        validate_query_vectors([self._query_vector])
        return DistributedPrimaryKeyVectorRead(self, executor)

    def read(self, splits):
        return self.read_plan(PrimaryKeyVectorScanPlan._from_splits(splits))

    def read_plan(self, plan, executor=None):
        if executor is not None:
            return self._with_executor(executor).read_plan(plan)
        if not isinstance(plan, PrimaryKeyVectorScanPlan):
            raise ValueError("Primary-key vector read requires a PrimaryKeyVectorScanPlan.")
        plan = primary_key_plan(self._table, plan)
        self._scoring_queries = {}
        self._index_metric = None
        index_type = VectorIndexOptions.resolve(
            self._table.options, None, self._vector_column.name, default_metric=False).index_type
        indexed_limit = self._indexed_search_limit(index_type)
        if indexed_limit > 2147483647:
            raise ValueError(
                "Vector search limit overflow: limit=%d, refine factor=%d"
                % (self._limit, indexed_limit // self._limit))
        # Match Java's separately bounded indexed and exact queues.  The ANN
        # queue must retain indexed_limit until exact reranking is complete.
        indexed_candidates = self._search_indexed_candidates(plan, indexed_limit)
        if self._configured_refine_factor(index_type) > 0 and indexed_candidates:
            indexed_candidates = self._rerank_indexed(
                plan, indexed_candidates, index_type)
        else:
            indexed_candidates = _top_k(indexed_candidates, self._limit)
        exact_candidates = []
        exact_plan = self._prepare_exact_search(plan)
        if exact_plan is not None:
            exact_candidates = self._search_exact_candidates(exact_plan)
        candidates = _top_k(
            (candidate
             for group in (indexed_candidates, exact_candidates)
             for candidate in group),
            self._limit)
        source_splits = [split.data_split for split in plan.splits()]
        return PrimaryKeyScoredResult(plan.snapshot_id, source_splits, candidates)

    def _search_indexed_candidates(self, plan, indexed_limit):
        futures = []
        contexts = []
        for split in plan.splits():
            for payload, source_meta, include_row_ids in _indexed_payloads(self._table, split):
                row_count = sum(source.row_count for source in source_meta.source_files)
                future = self._eval(
                    0, row_count - 1, [payload], self._query_vector,
                    indexed_limit, include_row_ids)
                futures.append(future)
                contexts.append((split, source_meta, include_row_ids))
        wait(futures)

        def indexed_candidate_iter():
            for future, context in zip(futures, contexts):
                yield from _localized_candidates(future.result(), *context)

        return _top_k(indexed_candidate_iter(), indexed_limit)

    def _prepare_exact_search(self, plan):
        if py_options.vector_index_search_mode(self._table.options) == GlobalIndexSearchMode.FAST:
            return None

        # When all index searches were filtered out, validate the persisted
        # metrics across buckets only if there is a live row to score.
        need_metric = self._index_metric is None and any(s.payloads for s in plan.splits())
        splits = _exact_search_splits(self._table, plan.splits(), need_metric)
        if not splits:
            return None
        if need_metric:
            indexes = [IndexVectorSearchSplit(0, payload.row_count - 1, [payload])
                       for split in plan.splits() for payload in split.payloads]
            self._load_raw_search_metrics(indexes)
        return PrimaryKeyVectorScanPlan(plan.snapshot_id, splits, plan.snapshot())

    def _load_raw_search_metrics(self, splits):
        # Match local PK index search and avoid creating a thread pool just to read metrics.
        for split in splits:
            self._load_index_metric(split)

    def _search_exact_candidates(self, plan):
        return _top_k(self._raw_candidates(plan), self._limit)

    def _rerank_batches(self, plan, candidates):
        """Yield physical row keys and matching vectors for exact reranking.

        Index search has already excluded deleted rows at this snapshot.
        Walk the candidate ranges in physical read order to pair each vector
        with its original position across Arrow batches.
        """
        sources = [split.data_split for split in plan.splits()]
        result = PrimaryKeyScoredResult(plan.snapshot_id, sources, candidates)
        read_table = self._table
        reader = read_table.new_read_builder().with_projection(
            [self._vector_column.name]).new_read()
        for split in result.splits:
            data = split.data_split()
            if len(data.files) != 1:
                raise ValueError("Primary-key vector rerank split must contain one data file.")
            # Clear deletion metadata only on the temporary single-file split.
            data.data_deletion_files = None
            prefix = (_partition_bytes(data.partition), data.bucket, data.files[0].file_name)
            ranges = split.row_ranges()
            keys = (prefix + (p,) for r in ranges for p in range(r.from_, r.to + 1))
            for batch in reader.to_arrow([split]).to_batches():
                batch_keys = list(islice(keys, batch.num_rows))
                if len(batch_keys) != batch.num_rows:
                    raise ValueError("Primary-key vector rerank read unexpected row.")
                yield batch_keys, batch.column(0)
            if next(keys, None) is not None:
                raise ValueError("Failed to read all primary-key vector candidates for reranking.")

    def _rerank_indexed(self, plan, candidates, index_type):
        selected = {}
        for candidate in candidates:
            key = _position_key(candidate)
            if key in selected:
                raise ValueError(
                    "Duplicate primary-key vector candidate %s." % (key,))
            selected[key] = candidate

        metric = self._search_metric(index_type)
        query = self._scoring_query(self._query_vector, metric)

        def reranked_iter():
            for keys, vectors in self._rerank_batches(plan, candidates):
                for key, score in zip(keys, _iter_arrow_scores(vectors, query)):
                    candidate = selected.pop(key, None)
                    if candidate is None:
                        raise ValueError("Primary-key vector rerank read unexpected position %s." % (key,))
                    if score is None:
                        raise ValueError("Primary-key vector candidate %s contains a null vector." % (key,))
                    yield candidate.with_score(score)

        reranked = _top_k(reranked_iter(), self._limit)
        if selected:
            raise ValueError(
                "Failed to read %d primary-key vector candidates for reranking."
                % len(selected))
        return reranked

    def _raw_candidates(self, plan):
        metric = self._search_metric(
            VectorIndexOptions.resolve(
                self._table.options, None, self._vector_column.name, default_metric=False).index_type)
        query = self._scoring_query(self._query_vector, metric)
        for split, data_file, positions, vectors in self._raw_batches(plan):
            for position, score in zip(positions, _iter_arrow_scores(vectors, query)):
                if score is not None:
                    yield PrimaryKeySearchPosition(
                        _partition_bytes(split.data_split.partition), split.data_split.bucket,
                        data_file.file_name, position, score)

    def _raw_batches(self, plan):
        """Read each selected file once, retaining its live physical row positions."""
        from pypaimon.execution.python.read.split_read import _PreloadedDeletionVectorSplit

        read_table = self._table
        read_builder = read_table.new_read_builder().with_projection(
            [self._vector_column.name])
        reader = read_builder.new_read()
        for split in plan.splits():
            data = split.data_split
            preloaded = split.preloaded if isinstance(split, _ExactSearchSplit) else {}
            for data_file, ranges, deletion in _raw_files(split):
                if deletion is None:
                    single = DataSplit([data_file], data.partition, data.bucket, False)
                    deleted = ()
                else:
                    vector = preloaded.get(data_file.file_name)
                    if vector is None:
                        vector = DeletionVector.read(self._table.file_io, deletion)
                        if not _has_live_rows(data_file, ranges, vector):
                            continue
                    single = _PreloadedDeletionVectorSplit(
                        data_file, data.partition, data.bucket, deletion, vector, raw_convertible=False)
                    deleted = vector.bit_map()
                read_split = (IndexedSplit(single, list(ranges), None)
                              if ranges is not None else single)
                position_iter = (p for p in range(data_file.row_count)
                                 if p not in deleted and _position_allowed(split, data_file.file_name, p))
                for batch in reader.to_arrow([read_split]).to_batches():
                    batch_positions = list(islice(position_iter, batch.num_rows))
                    if len(batch_positions) != batch.num_rows:
                        raise ValueError("Raw vector read returned an unexpected row.")
                    yield split, data_file, batch_positions, batch.column(0)
                try:
                    next(position_iter)
                    raise ValueError(
                        "Raw vector row count does not match physical positions.")
                except StopIteration:
                    pass


def _localized_candidates(result, split, source_meta, include_row_ids):
    if result is None:
        return
    score_getter = result.score_getter()
    for local_row_id in result.results():
        source, position = _localize(source_meta.source_files, local_row_id)
        # Enforce the same payload-local filter even if the index returns extra hits.
        if include_row_ids is not None and local_row_id not in include_row_ids:
            continue
        yield PrimaryKeySearchPosition(
            _partition_bytes(split.data_split.partition), split.data_split.bucket,
            source.file_name, position, score_getter(local_row_id))


def _rank_key(position):
    return (
        -position.score, position.partition_bytes, position.bucket,
        position.data_file_name, position.row_position)


def _top_k(candidates, limit):
    # nsmallest uses a size-K heap and preserves the previous total ordering.
    return nsmallest(limit, candidates, key=_rank_key)


def _localize(source_files, local_row_id):
    offset = 0
    for source in source_files:
        end = offset + source.row_count
        if offset <= local_row_id < end:
            return source, local_row_id - offset
        offset = end
    raise ValueError("Vector index returned out-of-range local row id %s." % local_row_id)


def _indexed_payloads(table, split):
    """Yield each searchable index file, its source metadata and its row ID filter.

    Check row ranges and deletion counts before loading any deletion vectors.
    Skipped sources still contribute to the row ID offsets of later files.
    """
    if not split.payloads:
        return
    deletions = split.data_split.data_deletion_files or ()
    # Map eligible file names to their deletion metadata, or None for files without a DV.
    active = {}
    for i, file in enumerate(split.data_split.files):
        ranges = split.row_ranges_by_file.get(file.file_name)
        if not file.row_count or (ranges is not None and not ranges):
            continue
        deletion = deletions[i] if i < len(deletions) else None
        if deletion is not None and deletion.cardinality == file.row_count:
            continue
        active[file.file_name] = deletion

    # Cache each file's deleted physical positions across payloads in this split.
    deleted = {}
    for payload in split.payloads:
        meta = PrimaryKeyIndexSourceMeta.from_index_file(payload)
        if deletions:
            for source in meta.source_files:
                name = source.file_name
                deletion = active.get(name)
                if deletion is not None and deletion.cardinality != 0 and name not in deleted:
                    deleted[name] = DeletionVector.read(table.file_io, deletion).bit_map()
        # Express the filter in this payload's row ID space. None allows all rows.
        # An empty bitmap lets us skip the payload.
        include = _include_row_ids(split, meta.source_files, deleted, active_files=active)
        if include is None or not include.is_empty():
            yield payload, meta, include


@dataclass(frozen=True)
class _ExactSearchSplit(PrimaryKeyVectorSearchSplit):
    # Only the first live file can have a DV loaded during metric validation.
    # Keep it local to this bucket and leave the captured plan untouched.
    preloaded: dict


def _exact_search_splits(table, splits, check_live_rows):
    """Prune empty buckets and files for both local and distributed search."""
    result = []
    for split in splits:
        if not split.uncovered_data_files:
            continue
        names = []
        preloaded = {}
        for file, ranges, deletion in _raw_files(split):
            # Probe only until the first live file. Leave all other bitmap
            # reads to the local reader or the bucket worker.
            if (check_live_rows and deletion is not None
                    and (ranges is not None or deletion.cardinality is None)):
                vector = DeletionVector.read(table.file_io, deletion)
                if not _has_live_rows(file, ranges, vector):
                    continue
                preloaded[file.file_name] = vector
            check_live_rows = False
            names.append(file.file_name)
        if names:
            result.append(_ExactSearchSplit(split.data_split, (), tuple(names),
                                            split.row_ranges_by_file, preloaded))
    return result


def _raw_files(split):
    """Skip files ruled out by metadata before scheduling or reading a bucket."""
    uncovered = set(split.uncovered_data_files)
    deletions = split.data_split.data_deletion_files or ()
    for i, file in enumerate(split.data_split.files):
        if file.file_name not in uncovered or not file.row_count:
            continue
        ranges = split.row_ranges_by_file.get(file.file_name)
        if ranges is not None and not ranges:
            continue
        deletion = deletions[i] if i < len(deletions) else None
        if deletion is not None and deletion.cardinality == file.row_count:
            continue
        if deletion is not None and deletion.cardinality == 0:
            deletion = None
        yield file, ranges, deletion


def _has_live_rows(file, ranges, vector):
    deleted = vector.bit_map()
    if ranges is None:
        return len(deleted) < file.row_count
    return any(deleted.range_cardinality(r.from_, r.to) < r.count() for r in ranges)


def _live_positions(table, row_count, deletion_file):
    deleted = set()
    if deletion_file is not None:
        deleted = set(DeletionVector.read(table.file_io, deletion_file).bit_map())
    return [position for position in range(row_count) if position not in deleted]


def _deleted_positions(table, plan):
    result = {}
    for split in plan.splits():
        deletions = split.data_split.data_deletion_files or []
        for index, data_file in enumerate(split.data_split.files):
            deletion = deletions[index] if index < len(deletions) else None
            if deletion is not None:
                result[(id(split), data_file.file_name)] = set(
                    DeletionVector.read(table.file_io, deletion).bit_map())
    return result


def _active_file_names(split):
    data_split = getattr(split, "data_split", None)
    if data_split is None:
        return None
    return {data_file.file_name for data_file in data_split.files}


def _position_allowed(split, file_name, position):
    ranges = split.row_ranges_by_file.get(file_name)
    return ranges is None or any(row_range.contains(position) for row_range in ranges)


def _allowed(split, file_name, position, active_files=_UNSET):
    if active_files is _UNSET:
        active_files = _active_file_names(split)
    if active_files is not None and file_name not in active_files:
        return False
    return _position_allowed(split, file_name, position)


def _include_row_ids(split, source_files, deleted_positions, active_files=_UNSET):
    """Map live, pre-filtered physical positions to payload-local row ids."""
    if active_files is _UNSET:
        active_files = _active_file_names(split)
    include = RoaringBitmap64()
    deleted_ids = RoaringBitmap64()
    offset = 0
    filtered = False
    for source in source_files:
        if active_files is not None and source.file_name not in active_files:
            filtered = True
            offset += source.row_count
            continue
        deleted = deleted_positions.get(source.file_name, ())
        ranges = split.row_ranges_by_file.get(source.file_name)
        if deleted or ranges is not None:
            filtered = True
        if ranges is None:
            if source.row_count > 0:
                include.add_range(offset, offset + source.row_count - 1)
        else:
            for row_range in ranges:
                start = max(0, row_range.from_)
                end = min(source.row_count - 1, row_range.to)
                if start <= end:
                    include.add_range(offset + start, offset + end)
        for position in deleted:
            if 0 <= position < source.row_count:
                deleted_ids.add(offset + position)
        offset += source.row_count
    if not filtered:
        return None
    return RoaringBitmap64.remove_all(include, deleted_ids)
