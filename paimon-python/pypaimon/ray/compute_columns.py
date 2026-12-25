# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from types import SimpleNamespace

from pypaimon.read.scan_distribution import shard_range
from pypaimon.multimodal.columns import _prepare_column_shard
from pypaimon.read.read_support import close_read_source
from pypaimon.read.plan import Plan
from pypaimon.write.backend_dispatch import create_shard_update_execution
from pypaimon.write.row_id_plan import capture_row_id_plan


class _ShardError(RuntimeError):
    def __init__(self, phase, error):
        self.phase = phase
        self.error = error
        # Ray pickles the exception arguments, but not its cause chain.
        super().__init__(phase, error)


def create_ray_column_worker(concurrency, ray_remote_args):
    concurrency = 4 if concurrency is None else concurrency
    if isinstance(concurrency, bool) or not isinstance(concurrency, int) or concurrency < 1:
        raise ValueError("concurrency must be a positive integer.")
    options = {} if ray_remote_args is None else dict(ray_remote_args)
    if "num_returns" in options:
        raise ValueError("Ray column computation manages num_returns; omit it from ray_remote_args.")
    if options.get("max_retries", 0) != 0 or options.get("retry_exceptions", False):
        raise ValueError("Ray column computation requires max_retries=0 and retry_exceptions=False.")
    options.update(max_retries=0, retry_exceptions=False)
    try:
        import ray
    except ModuleNotFoundError as error:
        if error.name != "ray":
            raise
        raise ImportError("Ray column computation requires pypaimon[ray].") from error
    # Defining the task validates its options and applies Ray's GPU worker exit policy.
    worker = ray.remote(**options)(_prepare_shard)

    # Ray defers these resource checks until task submission.
    resources = options.get("resources") or {}
    reserved = {"bundle", "memory", "object_store_memory"}.intersection(resources)
    if reserved:
        raise ValueError("Ray reserves resource names %s in ray_remote_args['resources']." % sorted(reserved))
    for name, quantity in resources.items():
        if not isinstance(quantity, (int, float)):
            raise ValueError("Ray resource quantities must be integers or floats.")
        if quantity > 0 and (not isinstance(name, str) or not name.isascii()):
            raise ValueError("Ray resource names must be ASCII strings.")
    return concurrency, worker


def prepare_ray_column_update(operation, table, commit_user, inputs, schema, fn, batch_size, concurrency, worker):
    import ray
    from ray.exceptions import RayTaskError

    plan = capture_row_id_plan(table)
    groups = [split for _, _, split in plan.groups]
    count = min(len(groups), concurrency)
    if not count:
        return [], 0

    context = ray.put((plan.table, commit_user, inputs, schema, fn, batch_size, plan.snapshot_id))
    pending = []
    try:
        try:
            for index in range(count):
                start, end = shard_range(len(groups), index, count)
                pending.append(worker.remote(context, groups[start:end]))
            results = ray.get(pending)
        except Exception as error:
            # Drain dispatched writers and retain their staged files.
            for ref in pending:
                try:
                    ray.get(ref)
                except Exception:
                    pass
            if isinstance(error, RayTaskError) and isinstance(error.cause, _ShardError):
                operation.phase = error.cause.phase
                raise error.cause.error from error
            raise
    except KeyboardInterrupt:
        # Cancel later submissions first so they cannot use slots freed by earlier tasks.
        for ref in reversed(pending):
            try:
                ray.cancel(ref)
            except Exception:
                pass
        raise
    return [message for messages, _ in results for message in messages], sum(rows for _, rows in results)


def _prepare_shard(context, splits):
    table, commit_user, inputs, schema, fn, batch_size, snapshot_id = context
    shard = create_shard_update_execution(
        table, inputs, schema.names, commit_user, 0, 1, plan=Plan(splits, snapshot_id=snapshot_id))
    progress = SimpleNamespace(phase="compute")
    try:
        result = _prepare_column_shard(shard, schema, fn, batch_size, progress)
    except BaseException as error:
        close_read_source(shard, error)
        if isinstance(error, Exception):
            raise _ShardError(progress.phase, error) from error
        raise
    try:
        shard.close()
    except Exception as error:
        raise _ShardError("close", error) from error
    return result
