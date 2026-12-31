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

"""Configuration and distributed operations shared by file-store writers."""

from typing import TYPE_CHECKING, Any, Dict, Optional

from pypaimon.table import sink

if TYPE_CHECKING:
    from ray.data import Dataset
    from pypaimon.ray.datasink import PaimonWriteResult


def validate_bucket_plan(table, bucket_plan):
    """Check the explicit partition layout before either backend creates a writer."""
    if not isinstance(bucket_plan, dict):
        raise TypeError('Bucket plan must be a dict mapping partition tuples to bucket counts')
    arity = len(table.partition_keys)
    for partition, count in bucket_plan.items():
        if not isinstance(partition, tuple):
            raise TypeError('Bucket plan partition keys must be tuples')
        if len(partition) != arity:
            raise ValueError('Bucket plan partition arity does not match the table schema')
        if isinstance(count, bool) or not isinstance(count, int) or not 0 < count <= 2147483647:
            raise ValueError('Bucket count must be a positive 32-bit integer')


def require_format_columns(table, names):
    """Format writes require each declared column once, in any order."""
    expected = table.field_names
    if len(names) != len(expected) or set(names) != set(expected):
        raise ValueError(f"Format table write schema mismatch: expected {expected}, got {names}")


class DistributedWrite:
    def write_ray(
        self,
        dataset: "Dataset",
        overwrite: bool = False,
        concurrency: Optional[int] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        hash_fixed_precluster: str = "auto",
        static_partition: Optional[dict] = None,
    ) -> Optional["PaimonWriteResult"]:
        """
        Write a Ray Dataset to Paimon table.

        Args:
            dataset: Ray Dataset to write. This is a distributed data collection
                from Ray Data (ray.data.Dataset).
            overwrite: Whether to overwrite existing data. Defaults to False.
                Builder-level or static_partition overwrite mode takes precedence.
            concurrency: Optional max number of Ray tasks to run concurrently.
                By default, dynamically decided based on available resources.
            ray_remote_args: Optional kwargs passed to :func:`ray.remote` in write tasks.
                For example, ``{"num_cpus": 2, "max_retries": 3}``.
            hash_fixed_precluster: Pre-clustering mode. ``"auto"`` follows
                table options, ``"off"`` disables it, and ``"map_groups"``
                explicitly enables HASH_FIXED grouping.
            static_partition: Optional partition spec to overwrite. When set,
                the Ray write runs in overwrite mode for this partition and
                overrides any builder-level partition spec.
        """
        from pypaimon.ray.write import _write_ray
        return _write_ray(self, dataset, overwrite, concurrency, ray_remote_args,
                          hash_fixed_precluster, static_partition)

    def _distributed_write_options(self, *, overwrite=False):
        return {}


class WriteBuilder:
    def with_restore_snapshot(self, snapshot_id: int):
        """Restore dynamic-bucket data and HASH state from a snapshot; 0 is empty."""
        if isinstance(snapshot_id, bool) or not isinstance(snapshot_id, int) or snapshot_id < 0:
            raise ValueError('Restore snapshot id must be a nonnegative integer')
        self.table._write.validate_restore_snapshot(self, snapshot_id)
        self.restore_snapshot_id = snapshot_id
        return self

    def with_commit_user(self, commit_user: str):
        """Set the identity shared by new writers, updates and committers.

        The default is a generated UUID. Reuse the same identity when restoring
        a stream application, and use different identities for independent
        applications. Configure it before creating operations; existing
        operations retain the identity they were created with.
        """
        if not isinstance(commit_user, str):
            raise TypeError('commit_user must be a string')
        self.commit_user = commit_user
        return self


class BatchWriteBuilder(WriteBuilder, sink.BatchWriteBuilder):
    def overwrite(self, static_partition: Optional[dict] = None):
        self.static_partition = {} if static_partition is None else dict(static_partition)
        return self


class TableUpdate:
    """Configuration common to the two execution backends."""

    def __init__(self, table, commit_user):
        self.table = table
        self.commit_user = commit_user
        self.projection = None

    def with_read_projection(self, projection):
        self.projection = projection

    def new_predicate_builder(self):
        return self.table.new_read_builder().new_predicate_builder()

    def new_shard_updator(self, shard_num, total_shard_count):
        from pypaimon.execution.common.row_id import validate_shard
        validate_shard(shard_num, total_shard_count, self.update_cols)
        return self._shard(shard_num, total_shard_count)


class BatchUpdate(TableUpdate):
    def upsert_by_arrow_with_key(self, table, upsert_keys):
        return self.upsert_by_key(table, upsert_keys)


class StreamUpdate(TableUpdate):
    def upsert_by_arrow_with_key(self, table, upsert_keys, commit_identifier):
        return self.upsert_by_key(table, upsert_keys, commit_identifier)
