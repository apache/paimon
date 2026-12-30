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

"""Python global index file construction."""

import threading
from concurrent.futures import FIRST_EXCEPTION, ThreadPoolExecutor, wait
from contextlib import ExitStack
from functools import cmp_to_key, partial
from typing import Callable, Iterable, List, Optional, Union

import pyarrow as pa
import pyarrow.compute as pc

from pypaimon.execution.python.common.index_options import IndexOptions
from pypaimon.execution.python.common import table_options as py_options
from pypaimon.execution.python.common.external_path_provider import IndexPathProvider, global_index_external_paths
from pypaimon.execution.python.globalindex.btree.btree_index_writer import (
    BTREE_IDENTIFIER,
    BTreeIndexWriter,
)
from pypaimon.execution.python.globalindex.bitmap.bitmap_index_writer import (
    BITMAP_IDENTIFIER,
    BitmapIndexWriter,
)
from pypaimon.execution.python.globalindex.build_plan import (
    filter_non_indexable_splits as _filter_non_indexable_splits,
    split_by_contiguous_unindexed_row_range as _split_by_contiguous_unindexed_row_range,
    split_by_global_index_shard as _split_by_global_index_shard,
    unindexed_row_ranges as _unindexed_row_ranges,
)
from pypaimon.globalindex.global_index_meta import GlobalIndexMeta
from pypaimon.execution.python.globalindex.key_serializer import create_serializer
from pypaimon.globalindex.full_text_options import FULL_TEXT_IDENTIFIER
from pypaimon.execution.python.write.native_full_text_index_writer import NativeFullTextIndexWriter
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.options import Options
from pypaimon.execution.python.globalindex.vector_index_options import VectorIndexOptions
from pypaimon.globalindex.vindex_options import VINDEX_IDENTIFIERS, is_multi_vector_type
from pypaimon.execution.python.globalindex.vindex.vindex_vector_index_writer import (
    ADD_BATCH_SIZE,
    VindexVectorIndexWriter,
)
from pypaimon.index.index_file_meta import IndexFileMeta
from pypaimon.execution.python.index.data_evolution_index_source_meta import DataEvolutionIndexSourceMeta
from pypaimon.manifest.index_manifest_entry import IndexManifestEntry
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.table.special_fields import SpecialFields
from pypaimon.utils.range import Range
from pypaimon.write.commit_message import CommitMessage


_SORTED_INDEX_IDENTIFIERS = (BTREE_IDENTIFIER, BITMAP_IDENTIFIER)
_GENERIC_INDEX_IDENTIFIERS = tuple(VINDEX_IDENTIFIERS) + (FULL_TEXT_IDENTIFIER,)
_SORTED_INDEX_RECORDS_PER_FILE_FLOATING = 1.2


class PythonGlobalIndexBuilder:
    """Algorithms invoked only by the Python index build path."""

    def __init__(self, request):
        self._table = request._table
        self._index_columns = list(request._index_columns)
        self._index_type = request._index_type
        self._user_options = dict(request._user_options)
        self._options = Options({**self._table.options.options.to_map(), **self._user_options})

        if (
            self._index_type not in _SORTED_INDEX_IDENTIFIERS
            and self._index_type not in _GENERIC_INDEX_IDENTIFIERS
        ):
            raise ValueError(
                "Python global index build currently supports %s and %s, got '%s'."
                % (
                    _SORTED_INDEX_IDENTIFIERS,
                    _GENERIC_INDEX_IDENTIFIERS,
                    self._index_type,
                )
            )
        if len(self._index_columns) != 1:
            raise ValueError(
                "Python global index build currently supports one column, got %s."
                % self._index_columns
            )
        column = self._index_columns[0]
        self._centroid_sharding = False
        if self._index_type in VINDEX_IDENTIFIERS:
            self._options, layout = self._resolve_vector_build_options(column)
            self._centroid_sharding = layout == "centroid"
        else:
            self._options = IndexOptions(self._options).global_index_options(self._index_type, column)
        self._core_options = CoreOptions(self._options)
        if not self._table.options.row_tracking_enabled():
            raise ValueError(
                "Table '%s' must enable 'row-tracking.enabled=true' before "
                "creating global index." % self._table.identifier
            )
        self._validate_unaware_bucket_table()
        if self._index_type in _GENERIC_INDEX_IDENTIFIERS:
            self._validate_generic_index_table()
        self._multi_vector = (self._index_type in VINDEX_IDENTIFIERS
                              and is_multi_vector_type(self._table.field_dict[column].type))
        if self._user_options.get("extra_fields") is not None and not self._centroid_sharding:
            raise ValueError("extra_fields requires a centroid-sharded vector index.")

    def _resolve_vector_build_options(self, column):
        # Keep flat procedure overrides separate from the table's field JSON.
        # A procedure can also replace a field JSON definition in the defaults.
        table_values = dict(self._table.options.options.to_map())
        field_keys = IndexOptions._field_index_option_keys(self._index_type, column)
        for key, value in self._user_options.items():
            if value is None:
                table_values.pop(key, None)
            elif key in field_keys:
                table_values[key] = value
        defaults = VectorIndexOptions.resolve(Options(table_values), self._index_type, column).options.to_map()
        # Rust treats only values introduced by a field declaration as field defaults.
        declared = {key: value for key, value in defaults.items() if value != table_values.get(key)}
        explicit_values = {key: value for key, value in self._user_options.items() if value is not None}
        explicit = VectorIndexOptions.resolve(
            Options(explicit_values), self._index_type, column, default_metric=False).options.to_map()
        field_key = "fields.%s.sharding" % column
        index_key = self._index_type + ".sharding"
        layout = next((str(value).strip() for value in (
            explicit.get(field_key), explicit.get(index_key), explicit.get("sharding"),
            declared.get(field_key), declared.get(index_key), declared.get("sharding"),
            table_values.get(field_key), table_values.get(index_key),
        ) if value is not None), "range")
        if layout not in ("range", "centroid"):
            raise ValueError("%s must be range or centroid, got %s" % (index_key, layout))
        return Options({**defaults, **explicit}), layout

    def _validate_unaware_bucket_table(self) -> None:
        # Global index files live in bucket 0 and are keyed by the table-wide
        # _ROW_ID, so every index type needs an unaware-bucket table. Check the
        # table options: caller options only tune the index build.
        bucket = self._table.options.bucket()
        if bucket != -1:
            raise ValueError(
                "Global index only supports unaware-bucket tables "
                "(bucket = -1), but table '%s' has bucket = %s."
                % (self._table.identifier, bucket)
            )

    def _validate_generic_index_table(self) -> None:
        if (self._table.options.deletion_vectors_enabled()
                and not (self._index_type in VINDEX_IDENTIFIERS
                         and self._table.options.data_evolution_enabled())):
            raise ValueError(
                "Global index build with deletion vectors requires a native "
                "vector index on a data-evolution table. Table '%s', index type '%s'."
                % (self._table.identifier, self._index_type)
            )

    def build(self, partition_filter, *, execution="local", concurrency=None, ray_remote_args=None):
        if execution == "ray" and self._index_type not in VINDEX_IDENTIFIERS:
            raise ValueError("Python Ray index building supports only vector indexes.")
        if self._centroid_sharding or self._multi_vector:
            feature = 'Centroid-sharded vector indexes' if self._centroid_sharding else 'MultiVector indexes'
            raise NotImplementedError('%s require native.enabled and pypaimon-rust.' % feature)
        read_builder = self._table.new_read_builder()
        if partition_filter is not None:
            read_builder = read_builder.with_partition_filter(partition_filter)

        scan = read_builder.new_scan()
        plan = scan.plan_all()
        splits = plan.splits()
        if not splits:
            return []

        index_field = self._table.field_dict[self._index_columns[0]]
        snapshot = self._snapshot_for_plan(plan)
        unindexed_ranges = _unindexed_row_ranges(
            self._table,
            snapshot,
            partition_filter,
            index_field.id,
            self._index_type,
        )
        if not unindexed_ranges:
            return []

        if self._index_type in _GENERIC_INDEX_IDENTIFIERS:
            splits = _filter_non_indexable_splits(
                self._table, splits, self._index_columns)
            if not splits:
                return []

        read_type = [index_field, SpecialFields.ROW_ID]
        from pypaimon.read.table_read import TableRead

        table_read = TableRead(
            table=self._table,
            predicate=None,
            read_type=read_type,
        )
        index_paths = IndexPathProvider(self._table)

        if self._index_type in _SORTED_INDEX_IDENTIFIERS:
            return self._build_sorted_index(
                splits, unindexed_ranges, index_field, table_read, index_paths,
                DataEvolutionIndexSourceMeta(snapshot.id).serialize() if snapshot else None)
        if execution == "ray":
            from pypaimon.execution.python.globalindex.ray_index_build import build_vector_index
            return build_vector_index(
                self, splits, unindexed_ranges, index_field, table_read,
                index_paths, concurrency, ray_remote_args)
        return self._build_generic_index(
            splits, unindexed_ranges, index_field, table_read, index_paths)

    def _snapshot_for_plan(self, plan):
        snapshot_id = getattr(plan, "snapshot_id", None)
        snapshot_manager = self._table.snapshot_manager()
        if snapshot_id is not None:
            return snapshot_manager.get_snapshot_by_id(snapshot_id)
        return snapshot_manager.get_latest_snapshot()

    def _build_sorted_index(
        self, splits, unindexed_ranges, index_field, table_read, index_paths,
        source_meta=None,
    ) -> List[CommitMessage]:
        key_serializer = create_serializer(index_field.type)
        configured_records_per_range = (
            py_options.sorted_index_records_per_range(self._core_options))
        if configured_records_per_range <= 0:
            raise ValueError("sorted-index.records-per-file must be positive.")
        records_per_range = int(
            configured_records_per_range
            * _SORTED_INDEX_RECORDS_PER_FILE_FLOATING
        )

        shards = _split_by_contiguous_unindexed_row_range(splits, unindexed_ranges)
        parallelism = self._build_parallelism()
        # A range can produce multiple files. External roots must be allocated
        # in file order, which is known only after reading and sorting each range.
        # Keep authorization callbacks on the original caller thread.
        if index_paths.is_external or self._table.options.query_auth_enabled:
            parallelism = 1
        tasks = (
            partial(self._build_sorted_shard, split, row_range, index_field, table_read,
                    index_paths, source_meta, key_serializer, records_per_range)
            for split, row_range in shards
        )
        return self._build_shards(tasks, min(parallelism, len(shards)))

    def _build_sorted_shard(
        self, split, row_range, index_field, table_read, index_paths,
        source_meta, key_serializer, records_per_range,
    ) -> Optional[CommitMessage]:
        table = table_read.to_arrow([split])
        if table is None or table.num_rows == 0:
            return None
        rows = _extract_sorted_rows(
            table, self._index_columns[0], SpecialFields.ROW_ID.name, key_serializer, row_range)
        del table
        if not rows:
            return None
        # A failed range has no CommitMessage for the outer cleanup to inspect.
        # Retain only output paths so each writer can release its buffers.
        with ExitStack() as rollback:
            index_adds = []
            for chunk in _chunks(rows, records_per_range):
                index_path = index_paths.new_root_path()
                writer = self._create_sorted_index_writer(index_path, key_serializer)
                rollback.callback(self._table.file_io.delete_quietly, f"{index_path}/{writer.file_name}")
                try:
                    for key, row_id in chunk:
                        writer.write(key, row_id - row_range.from_)
                    result_entries = writer.finish()
                finally:
                    if isinstance(writer, BTreeIndexWriter):
                        writer.close()
                index_adds.extend(_to_index_manifest_entries(
                    self._table, split.partition, row_range, index_field.id,
                    self._index_type, result_entries, index_path, source_meta=source_meta))
            if not index_adds:
                return None
            message = CommitMessage(
                partition=tuple(split.partition.values), bucket=0, new_files=[], index_adds=index_adds)
            rollback.pop_all()
            return message

    def _create_sorted_index_writer(self, index_path: str, key_serializer):
        if self._index_type == BTREE_IDENTIFIER:
            return BTreeIndexWriter(
                self._table.file_io,
                index_path,
                key_serializer,
                block_size=self._core_options.get(py_options.BTREE_INDEX_BLOCK_SIZE).get_bytes(),
                bloom_filter_enabled=(
                    self._core_options.get(py_options.BTREE_INDEX_BLOOM_FILTER_ENABLED)),
            )
        if self._index_type == BITMAP_IDENTIFIER:
            return BitmapIndexWriter(
                self._table.file_io,
                index_path,
                key_serializer,
                dictionary_block_size=(
                    self._core_options.get(py_options.BITMAP_INDEX_DICTIONARY_BLOCK_SIZE).get_bytes()),
                compression=self._core_options.get(py_options.BITMAP_INDEX_COMPRESSION),
            )
        raise ValueError("Unsupported sorted global index type: %s" % self._index_type)

    def _build_generic_index(
        self, splits, unindexed_ranges, index_field, table_read, index_paths
    ) -> List[CommitMessage]:
        rows_per_shard = self._core_options.get(py_options.GLOBAL_INDEX_ROW_COUNT_PER_SHARD)
        if rows_per_shard <= 0:
            raise ValueError(
                "Option 'global-index.row-count-per-shard' must be greater than 0."
            )

        parallelism = self._build_parallelism()
        shards = _split_by_global_index_shard(splits, rows_per_shard, unindexed_ranges)
        tasks = (
            partial(self._build_generic_shard, split, row_range, index_field, table_read,
                    index_paths.new_root_path())
            for split, row_range in shards
        )
        return self._build_shards(tasks, min(parallelism, len(shards)))

    def _build_parallelism(self) -> int:
        parallelism = self._core_options.get(CoreOptions.GLOBAL_INDEX_BUILD_PARALLELISM)
        if parallelism <= 0:
            raise ValueError("Option 'global-index.build.parallelism' must be greater than 0.")
        return parallelism

    def _build_shards(
        self, tasks: Iterable[Callable[[], Optional[CommitMessage]]], workers: int
    ) -> List[CommitMessage]:
        """Build in parallel, retaining only commit messages in shard order."""
        if workers <= 1:
            messages = []
            try:
                for task in tasks:
                    message = task()
                    if message is not None:
                        messages.append(message)
                return messages
            except BaseException:
                self._delete_uncommitted_indexes(messages)
                raise

        # Workers record their own output so that rollback never depends on the
        # future list being fully built. ThreadPoolExecutor.submit() enqueues the
        # work item before it starts an extra worker, so a submission that raises
        # (RuntimeError: can't start new thread) may still run its shard on an
        # already running worker.
        completed = []
        completed_lock = threading.Lock()

        def build_shard(task):
            message = task()
            if message is not None:
                with completed_lock:
                    completed.append(message)
            return message

        futures = []
        try:
            with ThreadPoolExecutor(
                max_workers=workers,
                thread_name_prefix="paimon-global-index-build",
            ) as executor:
                try:
                    for task in tasks:
                        futures.append(executor.submit(build_shard, task))
                except BaseException:
                    # Keep queued shards that have not started from building an
                    # index file this build is about to delete.
                    for future in futures:
                        future.cancel()
                    raise
                done, _ = wait(futures, return_when=FIRST_EXCEPTION)
                failed = next(
                    (future for future in futures
                     if future in done and future.exception() is not None),
                    None,
                )
                if failed is not None:
                    for future in futures:
                        future.cancel()
                    failed.result()

                # Futures are consumed in shard-plan order so index manifest
                # messages are deterministic even when shards finish out of order.
                results = [future.result() for future in futures]
            return [message for message in results if message is not None]
        except BaseException:
            # Exiting the executor waits for in-flight shards to close their
            # readers and writers, so ``completed`` is stable and fully visible
            # here. Delete every index that was built because build() will not
            # return commit messages after a failure.
            self._delete_uncommitted_indexes(completed)
            raise

    def _build_generic_shard(
        self, index_split, index_range, index_field, table_read, index_path: str, file_name=None
    ) -> Optional[CommitMessage]:
        writer = None
        try:
            with table_read._to_managed_arrow_batch_reader([index_split]) as batch_reader:
                for batch in batch_reader:
                    if batch.num_rows == 0:
                        continue
                    if writer is None:
                        writer = self._create_generic_index_writer(
                            index_path, index_field)
                        if file_name is not None:
                            writer.file_name = file_name
                    if self._index_type in VINDEX_IDENTIFIERS:
                        if batch.column(SpecialFields.ROW_ID.name).null_count:
                            raise ValueError(
                                "Cannot build global index because _ROW_ID is null.")
                        for offset in range(0, batch.num_rows, ADD_BATCH_SIZE):
                            _write_vector_batch(
                                writer, batch.slice(offset, ADD_BATCH_SIZE),
                                self._index_columns[0], index_range)
                    else:
                        for value, row_id in _extract_index_rows(
                            batch,
                            self._index_columns[0],
                            SpecialFields.ROW_ID.name,
                            index_range,
                        ):
                            writer.write(value, row_id - index_range.from_)
                    del batch

            if writer is None:
                return None

            index_adds = _to_index_manifest_entries(
                self._table,
                index_split.partition,
                index_range,
                index_field.id,
                self._index_type,
                writer.finish(),
                index_path,
            )
            if not index_adds:
                return None
            return CommitMessage(
                partition=tuple(index_split.partition.values),
                bucket=0,
                new_files=[],
                index_adds=index_adds,
            )
        except BaseException:
            if writer is not None:
                self._delete_writer_output(writer, index_path)
            raise
        finally:
            if writer is not None:
                writer.close()

    def _delete_writer_output(self, writer, index_path: str) -> None:
        file_name = getattr(writer, "file_name", None)
        if file_name:
            self._table.file_io.delete_quietly(
                "%s/%s" % (index_path.rstrip("/"), file_name))

    def _delete_uncommitted_indexes(self, messages) -> None:
        path_factory = self._table.path_factory().global_index_path_factory()
        for message in messages:
            for index_add in message.index_adds:
                index_file = index_add.index_file
                file_path = (
                    index_file.external_path
                    if index_file.external_path is not None
                    else path_factory.to_path(index_file.file_name)
                )
                self._table.file_io.delete_quietly(file_path)

    def _create_generic_index_writer(self, index_path: str, index_field):
        if self._index_type in VINDEX_IDENTIFIERS:
            return VindexVectorIndexWriter(
                self._table.file_io,
                index_path,
                index_field.type,
                self._index_type,
                self._options.to_map(),
                index_field.name,
                self._user_options,
            )
        if self._index_type == FULL_TEXT_IDENTIFIER:
            return NativeFullTextIndexWriter(
                self._table.file_io,
                index_path,
                index_field.type,
                self._options.to_map(),
            )
        raise ValueError("Unsupported generic global index type: %s" % self._index_type)


def _extract_sorted_rows(
    table: pa.Table,
    index_column: str,
    row_id_column: str,
    key_serializer,
    row_range: Optional[Range] = None,
):
    keys = table.column(index_column).to_pylist()
    row_ids = table.column(row_id_column).to_pylist()
    rows = []
    for key, row_id in zip(keys, row_ids):
        if row_id is None:
            raise ValueError("Cannot build global index because _ROW_ID is null.")
        row_id = int(row_id)
        if row_range is not None and not row_range.contains(row_id):
            continue
        rows.append((key, row_id))

    comparator = key_serializer.create_comparator()

    def compare(left, right):
        left_key = left[0]
        right_key = right[0]
        if left_key is None and right_key is None:
            return 0
        if left_key is None:
            return -1
        if right_key is None:
            return 1
        return comparator(left_key, right_key)

    return sorted(rows, key=cmp_to_key(compare))


def _write_vector_batch(writer, batch, index_column, row_range):
    row_ids = batch.column(SpecialFields.ROW_ID.name)
    if row_ids.null_count:
        raise ValueError("Cannot build global index because _ROW_ID is null.")
    vectors = batch.column(index_column)
    selected = pc.and_(
        pc.greater_equal(row_ids, row_range.from_),
        pc.less_equal(row_ids, row_range.to),
    )
    if not pc.all(selected).as_py():
        row_ids = pc.filter(row_ids, selected)
        vectors = pc.filter(vectors, selected)
    writer.write_batch(vectors, pc.subtract(row_ids, row_range.from_))


def _extract_index_rows(
    table: Union[pa.Table, pa.RecordBatch],
    index_column: str,
    row_id_column: str,
    row_range: Optional[Range] = None,
):
    values = table.column(index_column).to_pylist()
    row_ids = table.column(row_id_column).to_pylist()
    rows = []
    for value, row_id in zip(values, row_ids):
        if row_id is None:
            raise ValueError("Cannot build global index because _ROW_ID is null.")
        row_id = int(row_id)
        if row_range is not None and not row_range.contains(row_id):
            continue
        rows.append((value, row_id))
    return rows


def _chunks(rows, size):
    for start in range(0, len(rows), size):
        yield rows[start:start + size]


def _to_index_manifest_entries(
    table,
    partition: GenericRow,
    row_range: Range,
    index_field_id: int,
    index_type: str,
    result_entries,
    index_path: str,
    source_meta=None,
) -> List[IndexManifestEntry]:
    is_external = bool(global_index_external_paths(table.options))
    entries = []
    for result in result_entries:
        file_path = f"{index_path}/{result.file_name}"
        file_size = table.file_io.get_file_size(file_path)
        external_path = file_path if is_external else None
        index_file = IndexFileMeta(
            index_type=index_type,
            file_name=result.file_name,
            file_size=file_size,
            row_count=result.row_count,
            global_index_meta=GlobalIndexMeta(
                row_range_start=row_range.from_,
                row_range_end=row_range.to,
                index_field_id=index_field_id,
                extra_field_ids=None,
                index_meta=result.meta,
                source_meta=source_meta,
            ),
            external_path=external_path,
        )
        entries.append(
            IndexManifestEntry(
                kind=0,
                partition=partition,
                bucket=0,
                index_file=index_file,
            )
        )
    return entries
