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

"""Schedule the selected Python vector-index builder on Ray workers."""


def build_vector_index(shards, context, index_paths, concurrency, remote_args):
    import ray
    from pypaimon.execution.python.globalindex.index_file_utils import new_global_index_file_name

    builder = context.builder
    # Allocate paths before dispatch, so failed/lost result delivery cannot hide
    # files from cleanup. Workers never publish index manifests or snapshots.
    outputs = [(index_paths.new_root_path(), new_global_index_file_name("vindex-" + builder._index_type))
               for _ in shards]
    context_ref = ray.put(context)
    remote = ray.remote(_build_shard).options(**remote_args)
    pending = {}
    results = {}
    next_shard = 0
    try:
        while pending or next_shard < len(shards):
            while len(pending) < concurrency and next_shard < len(shards):
                ref = remote.remote(context_ref, shards[next_shard], outputs[next_shard])
                pending[ref] = next_shard
                next_shard += 1
            ready, _ = ray.wait(list(pending), num_returns=1)
            ref = ready[0]
            results[pending.pop(ref)] = ray.get(ref)
        return [results[i] for i in range(len(shards)) if results[i] is not None]
    except BaseException:
        # Do not delete a file while another worker may still be writing it.
        # Stop submissions and drain every dispatched task before cleanup.
        for ref in pending:
            try:
                ray.get(ref)
            except BaseException:
                pass
        for root, name in outputs:
            builder._table.file_io.delete_quietly(f"{root}/{name}")
        raise


def _build_shard(context, shard, output):
    index_path, file_name = output
    return context.builder._build_generic_shard(*shard, context, index_path, file_name=file_name)
