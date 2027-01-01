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

import logging
import random
from typing import Dict, List, Tuple

import pyarrow as pa

from pypaimon.execution.python.common import table_options as py_options
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.schema.data_types import PyarrowFieldParser, is_blob_file_field, is_blob_type
from pypaimon.execution.common.commit_message import CommitMessage
from pypaimon.execution.python.write.row_utils import (
    normalize_inline_blob_row, require_columns, row_values_to_arrow_table,
)
from pypaimon.execution.python.schema.arrow_schema import project_arrow_batch
from pypaimon.execution.python.write.writer.append_only_data_writer import AppendOnlyDataWriter
from pypaimon.execution.python.write.writer.dedicated_format_writer import DedicatedFormatWriter
from pypaimon.execution.python.write.writer.data_vector_writer import DataVectorWriter
from pypaimon.execution.python.write.writer.data_writer import DataWriter
from pypaimon.execution.python.write.writer.key_value_data_writer import (
    KeyValueDataWriter,
    merge_seq_intervals,
)
from pypaimon.execution.python.write.writer.postpone_data_writer import PostponeDataWriter
from pypaimon.table.bucket_mode import BucketMode


logger = logging.getLogger(__name__)
_MIN_COMMIT_IDENTIFIER = -(1 << 63)


class FileStoreWrite:
    """Base class for file store write operations."""

    def __init__(self, table, commit_user):
        from pypaimon.execution.python.file_store_table import FileStoreTable
        from pypaimon.execution.python.common.table_options import MergeEngine
        from pypaimon.execution.python.read.merge_engine_support import check_sequence_field_supported

        # TableWrite constructs this before the row-key extractor, whose
        # dynamic bucket index must not retain hashes for rejected writes.
        check_sequence_field_supported(table)
        if table.is_primary_key_table and table.options.get(py_options.MERGE_ENGINE) == MergeEngine.AGGREGATE:
            from pypaimon.execution.python.read.merge_engine_support import (check_supported)

            check_supported(table)

        self.table: FileStoreTable = table
        self._commit_user = commit_user
        self.data_writers: Dict[Tuple, DataWriter] = {}
        self._runtime_total_buckets: Dict[Tuple, int] = {}
        self._last_modified_commit_identifiers = {}
        self._written_buckets = set()
        # Factory lifecycle guards survive idle retirement of every bucket.
        self._ever_written = False
        self._prepared_writer_lifecycle = None
        self.max_seq_numbers: dict = {}
        self._bucket_delete_seq_ranges: dict = {}
        self._delete_range_snapshot_ids: dict = {}
        self._previous_total_buckets: dict = {}
        self.restore_snapshot_id = None
        self.write_cols = None
        self.blob_consumer = None
        self.blob_uri_reader_factory = None
        self.commit_identifier = 0
        self.options = CoreOptions(table.options.copy())
        self.changelog_producer = self.options.get(py_options.CHANGELOG_PRODUCER)
        self._configure_data_file_prefix(commit_user)

    def _configure_data_file_prefix(self, commit_user):
        if self.table.bucket_mode() == BucketMode.POSTPONE_MODE:
            self.options.set(py_options.DATA_FILE_PREFIX,
                             (f"{self.options.get(py_options.DATA_FILE_PREFIX)}-u-{commit_user}"
                              f"-s-{random.randint(0, 2 ** 31 - 2)}-w-"))

    def disable_rolling(self):
        """Disable size- and row-based file rolling."""
        max_value = py_options.TARGET_FILE_ROW_NUM.default_value()
        self.options.set(
            py_options.TARGET_FILE_SIZE, str(max_value))
        self.options.set(
            py_options.VECTOR_TARGET_FILE_SIZE, str(max_value))
        self.options.set(
            py_options.TARGET_FILE_ROW_NUM, str(max_value))

    def write(
        self,
        partition: Tuple,
        bucket: int,
        data: pa.RecordBatch,
        total_buckets=None,
    ):
        self._check_runtime_bucket(partition, bucket, total_buckets)
        key = (partition, bucket)
        if key not in self.data_writers:
            self._new_bucket_writer(partition, bucket)
        writer = self.data_writers[key]
        if self.write_cols is not None:
            data = project_arrow_batch(data, self.write_cols)
        writer.write(data)
        self._written_buckets.add(key)

    def _new_bucket_writer(self, partition, bucket):
        writer = self._create_data_writer(partition, bucket, self.options)
        key = (partition, bucket)
        self.data_writers[key] = writer
        self._ever_written = True

    def write_row(
        self,
        partition: Tuple,
        bucket: int,
        row,
        values_by_name: dict,
        total_buckets=None,
    ):
        key = (partition, bucket)
        columns = self.write_cols
        column_names = list(columns) if columns is not None else list(self.table.field_names)
        # InternalRows carry explicit field names and may arrive reordered.
        # Bind values by those names, then write the selected column order.
        require_columns(values_by_name, column_names, 'write_row')
        writer = self.data_writers.get(key)
        data = None
        if self._has_blob_columns():
            descriptor_fields = CoreOptions.blob_descriptor_fields(self.options)
            view_fields = CoreOptions.blob_view_fields(self.options)
            row, values_by_name = normalize_inline_blob_row(
                self.table, row, values_by_name, column_names, descriptor_fields, view_fields)
            if not self.table.is_primary_key_table:
                if writer is None:
                    inline_columns = descriptor_fields | view_fields
                    ordinary_columns = [
                        name for name in column_names
                        if name in inline_columns or not is_blob_file_field(self.table.field_dict[name])
                    ]
                    if ordinary_columns:
                        row_values_to_arrow_table(self.table, values_by_name, ordinary_columns)
            else:
                data = row_values_to_arrow_table(self.table, values_by_name, column_names)
                from pypaimon.execution.python.write.row_kind import with_row_kind
                data = with_row_kind(self.table, data, row)
        elif writer is None or not hasattr(writer, 'write_row'):
            data = row_values_to_arrow_table(self.table, values_by_name, column_names)
            from pypaimon.execution.python.write.row_kind import with_row_kind
            data = with_row_kind(self.table, data, row)

        self._check_runtime_bucket(partition, bucket, total_buckets)
        if writer is None:
            self._new_bucket_writer(partition, bucket)
        writer = self.data_writers[key]
        if isinstance(writer, DedicatedFormatWriter):
            writer.write_named_row(values_by_name)
        elif hasattr(writer, 'write_row'):
            writer.write_row(row)
        else:
            writer.write(data.to_batches()[0])
        self._written_buckets.add(key)

    def roll_before_group_if_needed(self, row_count: int):
        for writer in self.data_writers.values():
            if isinstance(writer, DedicatedFormatWriter):
                writer.roll_before_group_if_needed(row_count)

    def _check_runtime_bucket(self, partition, bucket, total_buckets):
        if total_buckets is None:
            return
        if (isinstance(total_buckets, bool)
                or not isinstance(total_buckets, int)
                or total_buckets <= 0):
            raise ValueError("Total number of buckets must be positive")
        if bucket < 0 or bucket >= total_buckets:
            raise ValueError(
                "Bucket {} is out of range [0, {})".format(
                    bucket, total_buckets
                )
            )

        partition = tuple(partition)
        previous = self._runtime_total_buckets.get(partition)
        if previous is not None and previous != total_buckets:
            raise RuntimeError(
                "Try to write partition {} with a new bucket num {}, but "
                "the previous bucket num is {}.".format(
                    partition, total_buckets, previous
                )
            )
        self._runtime_total_buckets[partition] = total_buckets

    def _check_bucket_count(self, partition):
        previous = self._previous_total_buckets.get(partition)
        if previous is None:
            return
        part_info = "table"
        if self.table.partition_keys:
            spec = self.table.path_factory().partition_spec(partition)
            part_info = "partition {" + ", ".join(
                "{}={}".format(key, value) for key, value in spec.items()) + "}"
        expected = self._runtime_total_buckets.get(partition, self.options.get(CoreOptions.BUCKET))
        raise RuntimeError(
            "Try to write {} with a new bucket num {}, but the previous bucket num is {}. "
            "Please switch to batch mode, and perform INSERT OVERWRITE to rescale current data layout first.".format(
                part_info, expected, previous))

    def _create_data_writer(self, partition: Tuple, bucket: int, options: CoreOptions) -> DataWriter:
        row_limit = options.get(py_options.TARGET_FILE_ROW_NUM)
        max_value = py_options.TARGET_FILE_ROW_NUM.default_value()
        if row_limit < 1:
            raise ValueError(
                "target-file-row-num should be at least 1")
        if row_limit > max_value:
            raise ValueError(
                f"target-file-row-num should be at most {max_value}")
        if row_limit != max_value:
            row_rolling_supported = (
                (self.table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED)
                 and not self.table.is_primary_key_table)
                or bucket == BucketMode.POSTPONE_BUCKET.value)
            if not row_rolling_supported:
                raise NotImplementedError(
                    "target-file-row-num is set on this table but pypaimon supports row-count "
                    "based file rolling only for data-evolution append and postpone tables; "
                    "unset it or write with Java/Flink/Spark.")

        # As in Java, every writer of a restored bucket checks the bucket count.
        if bucket >= 0 and self.table.bucket_mode() != BucketMode.BUCKET_UNAWARE:
            self._seq_number_stats(partition)
            self._check_bucket_count(partition)

        def max_seq_number():
            # DataFileMeta.getMaxSequenceNumber returns -1 for an empty bucket.
            return self._seq_number_stats(partition).get(bucket, -1)

        # Dedicated Blob files are an append-table layout. PK tables with
        # managed BLOB columns require packs and references attached to their
        # key-value Parquet files, whereas inline BLOB fields
        # (blob-descriptor-field and blob-view-field) are stored directly in
        # the normal key-value data files.
        if self._has_blob_columns() and not self.table.is_primary_key_table:
            return DedicatedFormatWriter(
                table=self.table,
                partition=partition,
                bucket=bucket,
                max_seq_number=0,
                options=options,
                write_cols=self.write_cols,
                blob_consumer=self.blob_consumer,
                changelog_producer=self.changelog_producer,
                blob_uri_reader_factory=self.blob_uri_reader_factory,
            )
        elif self._has_managed_blob_columns() and self.table.is_primary_key_table:
            raise NotImplementedError(
                'Primary-key Blob writes require the native writer; '
                'enable native.enabled and write Arrow batches')
        elif self._has_vector_columns() and options.contains(CoreOptions.VECTOR_FILE_FORMAT):
            return DataVectorWriter(
                table=self.table,
                partition=partition,
                bucket=bucket,
                max_seq_number=0,
                options=options,
                write_cols=self.write_cols,
            )
        elif self.table.is_primary_key_table:
            writer_type = (PostponeDataWriter if bucket == BucketMode.POSTPONE_BUCKET.value
                           else KeyValueDataWriter)
            from pypaimon.execution.python.read.reader.aggregation_merge_function import (
                AggregateMergeFunction)
            from pypaimon.execution.python.read.reader.reducer_merge_function_wrapper import (
                ReducerMergeFunctionWrapper)
            merge_function = self._build_pk_merge_function()
            if writer_type is KeyValueDataWriter and isinstance(merge_function, AggregateMergeFunction):
                # Like Java SortBufferWriteBuffer. The postpone writer validates
                # retracts with the unwrapped function, as Java does.
                merge_function = ReducerMergeFunctionWrapper(merge_function)
            writer_kwargs = dict(
                table=self.table,
                partition=partition,
                bucket=bucket,
                max_seq_number=(0 if bucket == BucketMode.POSTPONE_BUCKET.value else max_seq_number()),
                options=options,
                merge_function=merge_function,
                changelog_producer=self.changelog_producer,
            )
            if writer_type is KeyValueDataWriter:
                delete_seq_ranges = []
                delete_seq_snapshot_id = 0
                delete_range_refresher = None
                if self._tracks_delete_sequence_ranges():
                    self._seq_number_stats(partition)
                    delete_seq_ranges = (
                        self._bucket_delete_seq_ranges.get(partition, {}).get(bucket, [])
                    )
                    delete_seq_snapshot_id = self._delete_range_snapshot_ids.get(partition, 0)
                    if self.restore_snapshot_id != 0:
                        delete_range_refresher = (
                            lambda since_id, p=partition, b=bucket:
                                self._refresh_bucket_delete_seq_ranges(p, b, since_id)
                        )
                writer_kwargs['external_delete_seq_ranges'] = delete_seq_ranges
                writer_kwargs['delete_seq_snapshot_id'] = delete_seq_snapshot_id
                writer_kwargs['delete_range_refresher'] = delete_range_refresher
            return writer_type(**writer_kwargs)
        else:
            seq_number = 0 if self.table.bucket_mode() == BucketMode.BUCKET_UNAWARE else max_seq_number()
            return AppendOnlyDataWriter(
                table=self.table,
                partition=partition,
                bucket=bucket,
                max_seq_number=seq_number,
                options=options,
                write_cols=self.write_cols,
                changelog_producer=self.changelog_producer
            )

    def _build_pk_merge_function(self):
        """Build the merge function for the in-memory write buffer.

        Shares ``merge_engine_dispatch.build_merge_function`` with the
        read path so the supported engines (deduplicate, first-row,
        partial-update with no out-of-scope options) cannot drift
        between sides.

        Aggregation options are validated with the read-side guard at writer
        construction. Unsupported configurations must not be committed using
        fallback merge semantics that discard input values.

        Partial-update with out-of-scope options (sequence-group,
        per-field aggregator, ignore-delete, remove-record-on-sequence-group) does
        **not** fall back: ``partial_update_unsupported_options`` sees
        the configured keys and re-raises, so the first
        ``write_arrow`` call (where ``_create_data_writer`` first runs)
        surfaces the error. Silently degrading to dedupe there is the
        same live corruption pattern this PR exists to close.

        Outside sparse-update tables, ``with_write_type`` (column-subset writes) is
        also rejected here. The buffer layout
        ``_add_system_fields`` produces would carry only the subset
        on the value side, while a ``MergeFunction`` such as
        ``PartialUpdateMergeFunction`` is built against the full table
        arity -- the two sides would mismatch on
        ``KeyValue.value.get_field`` and raise ``IndexError`` at
        flush time. Refusing it explicitly avoids that obscure failure
        and keeps the supported surface narrow.

        The value-side schema must match the layout
        ``KeyValueDataWriter`` flushes -- ``_add_system_fields`` keeps
        every original user column on the value side (the primary keys
        are duplicated as ``_KEY_<pk>`` columns to the left of the
        value side). So ``value_arity`` here is ``len(table.fields)``,
        not ``len(table.fields) - len(primary_keys)``.
        """
        from pypaimon.execution.python.merge_engine_dispatch import (
            build_merge_function, partial_update_unsupported_options)
        from pypaimon.execution.python.common.table_options import MergeEngine

        engine = self.options.get(py_options.MERGE_ENGINE)
        raw_options = self.options.to_map()

        if engine == MergeEngine.SPARSE_UPDATE:
            from pypaimon.execution.python.read.reader.sparse_update_merge_function import SparseUpdateMergeFunction
            return SparseUpdateMergeFunction(
                len(self.table.trimmed_primary_keys), [f.id for f in self.table.fields])

        if self.write_cols is not None:
            raise NotImplementedError(
                "with_write_type is not yet supported on primary-key "
                "tables: the writer-side merge buffer assumes the "
                "input batch carries the full table schema. Drop the "
                "with_write_type call or write the missing columns as "
                "nulls in the input batch."
            )

        # PARTIAL_UPDATE + out-of-scope option: never silently fall
        # back -- forward the read-side error verbatim so writes fail
        # before the first flush rather than corrupt the file.
        if engine == MergeEngine.PARTIAL_UPDATE \
                and partial_update_unsupported_options(raw_options):
            return build_merge_function(
                engine=engine, raw_options=raw_options,
                key_arity=len(self.table.trimmed_primary_keys),
                value_arity=len(self.table.table_schema.fields),
                value_field_nullables=[
                    f.type.nullable for f in self.table.table_schema.fields],
                value_field_names=[
                    f.name for f in self.table.table_schema.fields],
            )

        if engine == MergeEngine.AGGREGATE:
            from pypaimon.execution.python.read.reader.aggregation_merge_function import (
                AggregateMergeFunction,
                build_field_aggregators,
            )
            fields = self.table.table_schema.fields
            return AggregateMergeFunction(
                key_arity=len(self.table.trimmed_primary_keys),
                value_arity=len(fields),
                field_aggregators=build_field_aggregators(
                    fields, self.table.primary_keys, self.options),
                nullables=[f.type.nullable for f in fields],
                value_field_names=[f.name for f in fields],
                remove_record_on_delete=py_options.aggregation_remove_record_on_delete(self.options),
            )

        all_value_fields = self.table.table_schema.fields
        return build_merge_function(
            engine=engine, raw_options=raw_options,
            key_arity=len(self.table.trimmed_primary_keys),
            value_arity=len(all_value_fields),
            value_field_nullables=[
                f.type.nullable for f in all_value_fields],
            value_field_names=[f.name for f in all_value_fields],
        )

    def _has_blob_columns(self) -> bool:
        """Check if the table schema contains blob columns."""
        return any(is_blob_file_field(field) for field in self.table.table_schema.fields)

    def _has_managed_blob_columns(self) -> bool:
        """Check if the table schema contains non-inline (managed) blob columns."""
        inline_fields = (
            CoreOptions.blob_descriptor_fields(self.options)
            | CoreOptions.blob_view_fields(self.options)
        )
        return any(
            is_blob_file_field(field)
            and not (is_blob_type(field.type) and field.name in inline_fields)
            for field in self.table.table_schema.fields
        )

    def _has_vector_columns(self) -> bool:
        from pypaimon.schema.data_types import VectorType
        return any(isinstance(f.type, VectorType) for f in self.table.table_schema.fields)

    def prepare_commit(self, commit_identifier) -> List[CommitMessage]:
        messages = self._prepare_commit_messages(commit_identifier)
        self._release_prepared_files()
        return messages

    def _prepare_commit_messages(self, commit_identifier) -> List[CommitMessage]:
        """Collect files while their parent is still preparing the complete increment."""
        self.commit_identifier = commit_identifier
        self._prepared_writer_lifecycle = None
        # Resolve metadata before draining any writer, so lookup failures leave
        # every partition's pending rows and prepared files available for retry.
        idle_writers = self._idle_append_writers()
        commit_messages = []
        modified_writers = set()
        for (partition, bucket), writer in self.data_writers.items():
            committed_files = writer.prepare_commit()
            changelog_files = writer.prepare_changelog_commit()
            if committed_files or changelog_files:
                modified_writers.add((partition, bucket))
                commit_message = CommitMessage(
                    partition=partition,
                    bucket=bucket,
                    new_files=committed_files,
                    changelog_files=changelog_files,
                    total_buckets=self._runtime_total_buckets.get(partition),
                )
                commit_messages.append(commit_message)
        self._prepared_writer_lifecycle = (
            commit_identifier, modified_writers, idle_writers - modified_writers)
        return commit_messages

    def _idle_append_writers(self):
        if self.table.is_primary_key_table or not any(
                identifier != _MIN_COMMIT_IDENTIFIER
                for identifier in self._last_modified_commit_identifiers.values()):
            # Like Java, the first prepare must retain all newly opened writers.
            return set()
        mode = self.table.bucket_mode()
        if mode not in (BucketMode.BUCKET_UNAWARE, BucketMode.HASH_FIXED):
            return set()
        idle = set(self.data_writers).difference(self._written_buckets)
        if not idle or mode == BucketMode.BUCKET_UNAWARE:
            return idle
        latest_identifier = self._latest_committed_identifier_from_filesystem()
        if latest_identifier is None:
            return set()
        return {key for key in idle
                if self._last_modified_commit_identifiers.get(key, _MIN_COMMIT_IDENTIFIER) < latest_identifier}

    def _latest_committed_identifier_from_filesystem(self):
        # Java FileSystemWriteRestore uses filesystem snapshots for writer
        # cleanup, independently of catalog loaders and a caller's read view.
        manager = self.table.snapshot_manager()
        try:
            snapshot = manager._get_latest_snapshot_from_filesystem()
        except FileNotFoundError:
            return None
        while snapshot is not None:
            if snapshot.commit_user == self._commit_user:
                return snapshot.commit_identifier
            if snapshot.id <= 1:
                break
            try:
                snapshot = manager.get_snapshot_by_id(snapshot.id - 1)
            except FileNotFoundError:
                # Expiration can race the exists/read pair. A gap ends the
                # search; permission, transport and decoding errors propagate.
                break
        return None

    def _release_prepared_files(self):
        lifecycle = self._prepared_writer_lifecycle
        if lifecycle is not None:
            _, _, retired = lifecycle
            # All data/index preparations succeeded. Close idle writers before
            # releasing metadata, so a close failure can still retry the files
            # prepared by active writers in this checkpoint.
            for key in retired:
                self.data_writers[key].close()
        # Hand off only after every partition prepared successfully. Until
        # then, close/abort must still clean up files from earlier partitions.
        for writer in self.data_writers.values():
            writer._release_prepared_files()
        if lifecycle is not None:
            identifier, modified, retired = lifecycle
            for key in modified:
                self._last_modified_commit_identifiers[key] = identifier
            for key in retired:
                del self.data_writers[key]
                self._last_modified_commit_identifiers.pop(key, None)
            partitions = {partition for partition, _ in self.data_writers}
            for partition in set(self._runtime_total_buckets).difference(partitions):
                del self._runtime_total_buckets[partition]
        self._written_buckets.clear()
        self._prepared_writer_lifecycle = None
        # Existing bucket writers keep their advancing sequence counters. A
        # bucket opened after this checkpoint must restore from the latest
        # snapshot rather than reuse another bucket's earlier partition scan.
        self.max_seq_numbers.clear()
        self._bucket_delete_seq_ranges.clear()
        self._delete_range_snapshot_ids.clear()
        self._previous_total_buckets.clear()

    def close(self):
        """Close all data writers and clean up resources."""
        for writer in self.data_writers.values():
            writer.close()
        self.data_writers.clear()
        self._runtime_total_buckets.clear()
        self._last_modified_commit_identifiers.clear()
        self._written_buckets.clear()
        self._prepared_writer_lifecycle = None

    def abort(self):
        """Abort all data writers and clean up files produced by this write."""
        for writer in self.data_writers.values():
            try:
                writer.abort()
            except Exception as e:
                logger.warning("Failed to abort data writer.", exc_info=e)
        self.data_writers.clear()
        self._runtime_total_buckets.clear()
        self._last_modified_commit_identifiers.clear()
        self._written_buckets.clear()
        self._prepared_writer_lifecycle = None

    def _seq_number_stats(self, partition: Tuple) -> Dict[int, int]:
        buckets = self.max_seq_numbers.get(partition)
        if buckets is None:
            buckets = self._load_seq_number_stats(partition)
            self.max_seq_numbers[partition] = buckets
        return buckets

    def _sequence_read_table(self):
        if self.restore_snapshot_id is not None:
            snapshot = None
            if self.restore_snapshot_id != 0:
                snapshot = self.table.snapshot_manager().get_snapshot_by_id(self.restore_snapshot_id)
                if snapshot is None:
                    raise ValueError("Snapshot id '{}' doesn't exist".format(self.restore_snapshot_id))
            # Replace inherited selectors and mode, including an explicit empty
            # view for the writer's internal manifest lookup.
            return self.table._copy_with_snapshot(snapshot)
        # Read selectors select a caller's read view, not writer restore state.
        # Java FileSystemWriteRestore scans the latest committed snapshot unless
        # the writer explicitly requested a restore snapshot. Retain this
        # handle's schema and branch while replacing only the internal view.
        return self.table._copy_with_snapshot(self.table.snapshot_manager().get_latest_snapshot())

    def _tracks_delete_sequence_ranges(self) -> bool:
        from pypaimon.execution.python.common.table_options import MergeEngine

        return (
            self.table.is_primary_key_table
            and self.options.get(py_options.MERGE_ENGINE) == MergeEngine.AGGREGATE
            and py_options.aggregation_remove_record_on_delete(self.options)
            and bool(py_options.sequence_field(self.options))
        )

    def _extract_delete_seq_range(self, file_meta, sequence_fields):
        delete_count = file_meta.delete_row_count
        if delete_count == 0:
            return False, None
        stats = file_meta.value_stats
        if stats is None:
            return True, None
        min_row, max_row = stats.min_values, stats.max_values
        null_counts = stats.null_counts
        min_fields = getattr(min_row, "fields", None) or []
        max_fields = getattr(max_row, "fields", None) or []
        is_orc = (file_meta.external_path or file_meta.file_name).lower().endswith(".orc")
        lo_vals = []
        hi_vals = []
        for seq_name in sequence_fields:
            field = self.table.field_dict.get(seq_name)
            if field is None:
                return True, None
            idx = next((i for i, f in enumerate(min_fields) if f.id == field.id), None)
            if idx is None or idx >= len(max_fields) or max_fields[idx].id != field.id:
                return True, None
            if is_orc and str(min_fields[idx].type).upper().startswith("CHAR"):
                return True, None
            if null_counts is None or idx >= len(null_counts) or null_counts[idx] != 0:
                return True, None
            try:
                target_type = PyarrowFieldParser.from_paimon_type(field.type)
                if (PyarrowFieldParser.from_paimon_type(min_fields[idx].type) != target_type
                        or PyarrowFieldParser.from_paimon_type(max_fields[idx].type) != target_type):
                    return True, None
                lo, hi = min_row.get_field(idx), max_row.get_field(idx)
            except Exception:
                return True, None
            if lo is None or hi is None:
                return True, None
            lo_vals.append(lo)
            hi_vals.append(hi)
        return True, (tuple(lo_vals), tuple(hi_vals))

    def _refresh_bucket_delete_seq_ranges(
        self, partition: Tuple, bucket: int, since_snapshot_id: int
    ):
        if self.restore_snapshot_id == 0 or not self._tracks_delete_sequence_ranges():
            return since_snapshot_id, []
        snapshot_manager = self.table.snapshot_manager()
        latest = snapshot_manager.get_latest_snapshot()
        if latest is None or latest.id <= since_snapshot_id:
            return since_snapshot_id, []
        seq_fields = py_options.sequence_field(self.options)
        from pypaimon.execution.python.manifest.manifest_file_manager import ManifestFileManager
        from pypaimon.execution.python.manifest.manifest_list_manager import ManifestListManager
        manifest_list_manager = ManifestListManager(self.table)
        manifest_file_manager = ManifestFileManager(self.table)
        new_intervals = []
        expired_or_missing = False
        for sid in range(since_snapshot_id + 1, latest.id + 1):
            snap = latest if sid == latest.id else snapshot_manager.get_snapshot_by_id(sid)
            if snap is None:
                expired_or_missing = True
                break
            for manifest in manifest_list_manager.read_delta(snap):
                if manifest.num_added_files is not None and manifest.num_added_files == 0:
                    continue
                for entry in manifest_file_manager.read(
                    manifest.file_name, drop_stats=False, file_size=manifest.file_size
                ):
                    if (entry.kind == 0
                            and entry.bucket == bucket
                            and tuple(entry.partition.values) == partition):
                        has_delete, seq_range = self._extract_delete_seq_range(
                            entry.file, seq_fields
                        )
                        if has_delete:
                            if seq_range is None:
                                return latest.id, None
                            new_intervals.append(seq_range)
        if expired_or_missing:
            latest_table = self.table._copy_with_snapshot(latest)
            read_builder = latest_table.new_read_builder()
            pb = read_builder.new_predicate_builder()
            preds = [
                pb.is_null(k) if v is None else pb.equal(k, v)
                for k, v in zip(self.table.partition_keys, partition)
            ]
            scanner = read_builder.with_filter(
                pb.and_predicates(preds)
            ).new_scan()._execution._file_scanner()
            scanner.skip_level0 = False
            for entry in scanner.plan_files(keep_stats=True):
                if entry.bucket == bucket:
                    has_delete, seq_range = self._extract_delete_seq_range(
                        entry.file, seq_fields
                    )
                    if has_delete:
                        if seq_range is None:
                            return latest.id, None
                        new_intervals.append(seq_range)
        return latest.id, merge_seq_intervals(new_intervals)

    def _load_seq_number_stats(self, partition: Tuple) -> dict:
        # Overwrite ignores previous files, like Java's ignorePreviousFiles.
        if self.restore_snapshot_id == 0:
            self._bucket_delete_seq_ranges[partition] = {}
            self._delete_range_snapshot_ids[partition] = 0
            return {}
        read_builder = self._sequence_read_table().new_read_builder()
        predicate_builder = read_builder.new_predicate_builder()
        sub_predicates = []
        for key, value in zip(self.table.partition_keys, partition):
            # Java PartitionPredicate uses IS NULL for null partition values.
            # Equality to NULL cannot locate the files whose sequence we restore.
            sub_predicates.append(predicate_builder.is_null(key) if value is None
                                  else predicate_builder.equal(key, value))
        partition_filter = predicate_builder.and_predicates(sub_predicates)

        scanner = read_builder.with_filter(partition_filter).new_scan()._execution._file_scanner()
        # Sequence restoration reads file metadata, not query results. As in
        # Java's writer scan, include L0 and do not require SELECT or apply row
        # filters/masks to internal state. Public all-file scans require unrestricted access.
        scanner.skip_level0 = False

        max_seq_numbers = {}
        previous = None
        expected = self._runtime_total_buckets.get(partition, self.options.get(CoreOptions.BUCKET))
        seq_fields = (
            py_options.sequence_field(self.options)
            if self._tracks_delete_sequence_ranges() else []
        )
        delete_intervals_by_bucket = {}
        unbounded_delete_buckets = set()
        for entry in scanner.plan_files(keep_stats=bool(seq_fields)):
            # Check the whole partition, skipping postpone and dynamic files, like Java.
            if previous is None and 0 < entry.total_buckets != expected:
                previous = entry.total_buckets
            current_seq_num = entry.file.max_sequence_number
            existing_max = max_seq_numbers.get(entry.bucket, -1)
            if current_seq_num > existing_max:
                max_seq_numbers[entry.bucket] = current_seq_num
            if seq_fields and entry.bucket not in unbounded_delete_buckets:
                has_delete, seq_range = self._extract_delete_seq_range(entry.file, seq_fields)
                if has_delete:
                    if seq_range is None:
                        unbounded_delete_buckets.add(entry.bucket)
                        delete_intervals_by_bucket.pop(entry.bucket, None)
                    else:
                        delete_intervals_by_bucket.setdefault(
                            entry.bucket, []
                        ).append(seq_range)
        delete_ranges = {b: None for b in unbounded_delete_buckets}
        for b, ivals in delete_intervals_by_bucket.items():
            delete_ranges[b] = merge_seq_intervals(ivals)
        self._bucket_delete_seq_ranges[partition] = delete_ranges
        self._delete_range_snapshot_ids[partition] = scanner._scanned_snapshot_id or 0
        self._previous_total_buckets[partition] = previous
        return max_seq_numbers


class PostponeFixedBucketFileStoreWrite(FileStoreWrite):
    """File store write with runtime bucket counts for postpone tables."""

    def __init__(self, table, commit_user):
        super().__init__(table, commit_user)
        snapshot = table.snapshot_manager().get_latest_snapshot()
        self._check_from_snapshot = snapshot.id if snapshot is not None else 0

    def _sequence_read_table(self):
        return self.table.copy({'scan.snapshot-id': str(self._check_from_snapshot)})

    def _load_seq_number_stats(self, partition):
        if self._check_from_snapshot == 0:
            return {}
        return super()._load_seq_number_stats(partition)

    def _prepare_commit_messages(self, commit_identifier):
        messages = super()._prepare_commit_messages(commit_identifier)
        for message in messages:
            message.check_from_snapshot = self._check_from_snapshot
        return messages

    def _configure_data_file_prefix(self, commit_user):
        pass
